package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
)

var _ conversation.Store = (*Database)(nil)

const conversationColumns = `conversation_id, incident_id, source, title,
	       created_by, created_at, last_activity_at`

func (p *Database) OpenConversation(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	wanted conversation.NewConversation,
) (conversation.Conversation, error) {
	return audited(ctx, p, principal, organization, audit.ActionConversationOpened,
		func(ctx context.Context, transaction pgx.Tx) (
			conversation.Conversation, audit.Target, audit.Detail, error,
		) {
			row := transaction.QueryRow(ctx, `
				INSERT INTO conversation (conversation_id, org_id, incident_id, source,
				                          title, created_by, custom_title)
				VALUES ($1, $2, $3, $4, $5, $6, $5 <> '')
				RETURNING `+conversationColumns,
				uuid.New(), organization, nullableUUID(wanted.IncidentID),
				string(wanted.Source), wanted.Title, wanted.CreatedBy)

			opened, err := scanConversation(row)
			if err != nil {
				if isForeignKeyViolation(err) {
					return conversation.Conversation{}, audit.Target{}, nil,
						conversation.ErrIncidentUnknown
				}
				return conversation.Conversation{}, audit.Target{}, nil,
					fmt.Errorf("opening a conversation: %w", err)
			}
			return opened,
				audit.Target{Kind: audit.TargetConversation, ID: opened.ID.String()},
				nil, nil
		})
}

func (p *Database) conversationByID(
	ctx context.Context, organization uuid.UUID, id uuid.UUID,
) (conversation.Conversation, error) {
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return conversation.Conversation{}, err
	}
	row := pool.QueryRow(ctx, `
		SELECT `+conversationColumns+`
		  FROM conversation
		 WHERE conversation_id = $1 AND org_id = $2 AND deleted_at IS NULL`, id, organization)
	found, err := scanConversation(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return conversation.Conversation{}, conversation.ErrUnknown
	}
	if err != nil {
		return conversation.Conversation{}, fmt.Errorf("reading a conversation: %w", err)
	}
	return found, nil
}

func (p *Database) WebConversation(ctx context.Context, org, id uuid.UUID) (conversation.Conversation, error) {
	found, err := p.conversationByID(ctx, org, id)
	if err == nil && found.Source != conversation.SourceWeb {
		return conversation.Conversation{}, conversation.ErrUnknown
	}
	return found, err
}

func (p *Database) QueryConversations(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	page conversation.Page,
) (conversation.List, error) {
	if principal.Organization() != organization {
		return conversation.List{}, ErrNotAMember
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return conversation.List{}, err
	}
	sortField := page.Sort
	descending := page.Descending
	if sortField == "" {
		sortField = "lastActivityAt"
		descending = true
	}
	if sortField != "lastActivityAt" {
		return conversation.List{}, fmt.Errorf("conversation listing cannot order by %q", sortField)
	}
	scope := sortScope(sortField, descending)
	limit := pageLimit(page.Limit)
	cursorAt, cursorID, err := decodeTimeSortCursor(page.After, scope)
	if err != nil {
		return conversation.List{}, conversation.ErrBadCursor
	}

	arguments := []any{organization, limit + 1}
	narrowing := ""
	if cursorID != nil {
		arguments = append(arguments, *cursorAt, *cursorID)
		comparison := ">"
		if descending {
			comparison = "<"
		}
		narrowing = fmt.Sprintf(
			" AND (last_activity_at, conversation_id) %s ($%d, $%d)",
			comparison, len(arguments)-1, len(arguments))
	}
	if page.Search != "" {
		arguments = append(arguments, "%"+page.Search+"%")
		narrowing += fmt.Sprintf(" AND title ILIKE $%d", len(arguments))
	}
	if page.Incident != uuid.Nil {
		arguments = append(arguments, page.Incident)
		narrowing += fmt.Sprintf(" AND incident_id = $%d", len(arguments))
	}
	direction := "ASC"
	if descending {
		direction = "DESC"
	}
	rows, err := pool.Query(ctx, fmt.Sprintf(`
		SELECT `+conversationColumns+`
		  FROM conversation
		 WHERE org_id = $1 AND source = 'web' AND deleted_at IS NULL`+narrowing+`
		 ORDER BY last_activity_at %s, conversation_id %s
		 LIMIT $2`, direction, direction), arguments...)
	if err != nil {
		return conversation.List{}, fmt.Errorf("listing conversations: %w", err)
	}
	defer rows.Close()

	list := conversation.List{
		Conversations: make([]conversation.Conversation, 0, limit),
	}
	for rows.Next() {
		found, scanErr := scanConversation(rows)
		if scanErr != nil {
			return conversation.List{}, scanErr
		}
		if len(list.Conversations) == limit {
			last := list.Conversations[limit-1]
			list.Next = encodeTimeSortCursor(scope, last.LastActivityAt, last.ID)
			break
		}
		list.Conversations = append(list.Conversations, found)
	}
	if err := rows.Err(); err != nil {
		return conversation.List{}, fmt.Errorf("listing conversations: %w", err)
	}
	return list, nil
}

func (p *Database) ConversationDetail(
	ctx context.Context, organization uuid.UUID, id uuid.UUID, messages int,
) (conversation.Detail, error) {
	found, err := p.conversationByID(ctx, organization, id)
	if err != nil {
		return conversation.Detail{}, err
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return conversation.Detail{}, err
	}

	said, err := conversationMessages(ctx, pool, organization, id, messages)
	if err != nil {
		return conversation.Detail{}, err
	}

	turns, err := readConversationTurns(ctx, pool, organization, id, defaultPageSize, "")
	if err != nil {
		return conversation.Detail{}, err
	}
	return conversation.Detail{Conversation: found, Messages: said, Turns: turns.Turns, TurnsNext: turns.Next}, nil
}

func conversationMessages(ctx context.Context, queries querier, org, id uuid.UUID, limit int) ([]conversation.Message, error) {
	if limit <= 0 {
		limit = defaultPageSize
	}
	messages, err := readConversationMessages(ctx, queries, limit,
		`SELECT `+conversationMessageColumns+visibleConversationMessages+` ORDER BY m.sequence DESC LIMIT $3`,
		org, id, limit)
	slices.Reverse(messages)
	return messages, err
}

func insertConversationMessage(
	ctx context.Context, transaction pgx.Tx, organization, id uuid.UUID,
	said conversation.NewMessage, window conversation.Window, clientMessageID *uuid.UUID, providerMessageID string,
) (conversation.Message, error) {
	row := transaction.QueryRow(ctx, `
		INSERT INTO conversation_message (conversation_id, org_id, sequence, role,
		                                  author_id, author_name, text, window_from, window_until, client_message_id,
		                                  provider_message_id)
		SELECT $1, $2,
		       coalesce((SELECT max(sequence) FROM conversation_message
		                  WHERE org_id = $2 AND conversation_id = $1), 0) + 1,
		       $3, $4, $5, $6, $7, $8, $9, $10
		RETURNING sequence, role, author_id, author_name, text, source_reference,
		          investigation_id, created_at, window_from, window_until`,
		id, organization, int16(said.Role),
		said.AuthorID, said.AuthorName, said.Text, window.From, window.Until, clientMessageID, providerMessageID)
	written, err := scanMessage(row)
	if err != nil {
		return conversation.Message{}, fmt.Errorf("appending a message: %w", err)
	}
	if _, err := transaction.Exec(ctx, `
		UPDATE conversation SET last_activity_at = now()
		 WHERE conversation_id = $1 AND org_id = $2`, id, organization); err != nil {
		return conversation.Message{}, fmt.Errorf("stamping a conversation: %w", err)
	}
	return written, nil
}

func lockConversation(
	ctx context.Context, transaction pgx.Tx, organization uuid.UUID,
	id uuid.UUID,
) error {
	var found int
	if err := transaction.QueryRow(ctx, `
		SELECT 1
		  FROM conversation
		 WHERE conversation_id = $1 AND org_id = $2 AND deleted_at IS NULL
		   FOR NO KEY UPDATE`, id, organization).Scan(&found); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		return fmt.Errorf("locking a conversation: %w", err)
	}
	return nil
}

func scanConversation(row scanned) (conversation.Conversation, error) {
	var (
		found      conversation.Conversation
		incidentID *uuid.UUID
		source     conversation.Source
	)
	if err := row.Scan(&found.ID, &incidentID, &source, &found.Title,
		&found.CreatedBy, &found.CreatedAt, &found.LastActivityAt); err != nil {
		return conversation.Conversation{}, err
	}
	found.Source = source
	if incidentID != nil {
		found.IncidentID = *incidentID
	}
	return found, nil
}

func scanMessage(row scanned, extra ...any) (conversation.Message, error) {
	var (
		message         conversation.Message
		role            int16
		investigationID *uuid.UUID
		from, until     *time.Time
	)
	fields := []any{&message.Sequence, &role, &message.AuthorID,
		&message.AuthorName, &message.Text, &message.SourceReference, &investigationID,
		&message.CreatedAt, &from, &until}
	if err := row.Scan(append(fields, extra...)...); err != nil {
		return conversation.Message{}, fmt.Errorf("scanning a message: %w", err)
	}
	message.Role = conversation.Role(role)
	if investigationID != nil {
		message.InvestigationID = *investigationID
	}
	if from != nil {
		message.WindowFrom, message.WindowUntil = *from, *until
	}
	return message, nil
}

const maxQueuedMessages = 100

func lockOrganizationAdmissions(ctx context.Context, tx pgx.Tx, org uuid.UUID) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, org.String()); err != nil {
		return fmt.Errorf("locking Organization work admission: %w", err)
	}
	return nil
}

func checkConversationQueueCapacity(ctx context.Context, tx pgx.Tx, organization uuid.UUID) error {
	var queued int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM agent_execution
	    WHERE org_id = $1 AND status = 'queued' AND conversation_id IS NOT NULL`,
		organization).Scan(&queued); err != nil {
		return fmt.Errorf("counting queued Messages: %w", err)
	}
	if queued >= maxQueuedMessages {
		return conversation.ErrQueueFull
	}
	return nil
}
