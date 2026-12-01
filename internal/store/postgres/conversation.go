package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

var _ conversation.Store = (*Database)(nil)

func (p *Database) OpenConversation(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	wanted conversation.NewConversation,
) (conversation.Conversation, error) {
	if principal.Organization() != organization {
		return conversation.Conversation{}, ErrNotAMember
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return conversation.Conversation{}, err
	}
	var result conversation.Conversation
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		opened, err := queries.OpenConversation(ctx, dbgen.OpenConversationParams{
			ConversationID: uuid.New(),
			OrgID:          organization,
			IncidentID:     pgtype.UUID{Bytes: wanted.IncidentID, Valid: wanted.IncidentID != uuid.Nil},
			Source:         string(wanted.Source),
			Title:          wanted.Title,
			CreatedBy:      wanted.CreatedBy,
		})
		if isForeignKeyViolation(err) {
			return conversation.ErrIncidentUnknown
		}
		if err != nil {
			return fmt.Errorf("opening a conversation: %w", err)
		}
		result = conversationFromRow(dbgen.WebConversationRow(opened))
		return recordMutationAudit(ctx, queries, principal, audit.ActionConversationOpened,
			audit.Target{Kind: audit.TargetConversation, ID: result.ID.String()}, nil)
	})
	if err != nil {
		return conversation.Conversation{}, err
	}
	return result, nil
}

func (p *Database) WebConversation(ctx context.Context, org, id uuid.UUID) (conversation.Conversation, error) {
	if _, err := p.poolForOrganization(org); err != nil {
		return conversation.Conversation{}, err
	}
	found, err := p.queries.WebConversation(ctx, dbgen.WebConversationParams{
		OrgID: org, ConversationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return conversation.Conversation{}, conversation.ErrUnknown
	}
	if err != nil {
		return conversation.Conversation{}, fmt.Errorf("reading a conversation: %w", err)
	}
	return conversationFromRow(found), nil
}

func conversationFromRow(row dbgen.WebConversationRow) conversation.Conversation {
	return conversation.Conversation{
		ID: row.ConversationID, IncidentID: uuid.UUID(row.IncidentID.Bytes),
		Source: conversation.Source(row.Source), Title: row.Title, CreatedBy: row.CreatedBy,
		CreatedAt: row.CreatedAt, LastActivityAt: row.LastActivityAt,
	}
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
		SELECT conversation_id, incident_id, source, title,
		       created_by, created_at, last_activity_at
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

func (p *Database) DeleteConversation(ctx context.Context, principal authz.Principal, org, id uuid.UUID) error {
	if !principal.HavePermission(authz.ConversationWrite) || principal.Organization() != org {
		return ErrNotAMember
	}
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		_, err := queries.LockWebConversation(ctx, dbgen.LockWebConversationParams{
			OrgID: org, ConversationID: id,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		executions, err := queries.ListRevocableConversationExecutions(ctx, dbgen.ListRevocableConversationExecutionsParams{
			OrgID: org, ConversationID: id,
		})
		if err != nil {
			return err
		}
		for _, executionID := range executions {
			if _, _, err := revokeAgentExecution(ctx, queries, org, id, executionID, uuid.Nil); err != nil {
				return err
			}
		}
		if err := queries.DeleteConversationCheckpoints(ctx, dbgen.DeleteConversationCheckpointsParams{
			OrgID: org, ConversationID: id,
		}); err != nil {
			return err
		}
		if err := queries.ClearConversationPendingInput(ctx, dbgen.ClearConversationPendingInputParams{
			OrgID: org, ConversationID: id,
		}); err != nil {
			return err
		}
		// Execution and Tool Run foreign keys retain the Message identities.
		if err := queries.RedactConversationMessages(ctx, dbgen.RedactConversationMessagesParams{
			OrgID: org, ConversationID: id,
		}); err != nil {
			return err
		}
		if err := queries.SoftDeleteConversation(ctx, dbgen.SoftDeleteConversationParams{
			OrgID: org, ConversationID: id,
		}); err != nil {
			return err
		}
		return recordMutationAudit(ctx, queries, principal, audit.ActionConversationDeleted,
			audit.Target{Kind: audit.TargetConversation, ID: id.String()}, nil)
	})
}

func (p *Database) RenameConversation(ctx context.Context, principal authz.Principal, org, id uuid.UUID, title string) (conversation.Conversation, error) {
	if !principal.HavePermission(authz.ConversationWrite) || principal.Organization() != org {
		return conversation.Conversation{}, ErrNotAMember
	}
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return conversation.Conversation{}, err
	}
	var result conversation.Conversation
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		found, err := queries.RenameConversation(ctx, dbgen.RenameConversationParams{
			OrgID: org, ConversationID: id, Title: title,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		result = conversationFromRow(dbgen.WebConversationRow(found))
		return recordMutationAudit(ctx, queries, principal, audit.ActionConversationRenamed,
			audit.Target{Kind: audit.TargetConversation, ID: id.String()}, nil)
	})
	if err != nil {
		return conversation.Conversation{}, err
	}
	return result, nil
}

func (p *Database) setChatFallbackTitle(ctx context.Context, tx pgx.Tx, org, id uuid.UUID, sequence int64) (string, error) {
	queries := p.queries.WithTx(tx)
	text, err := queries.ChatFallbackMessage(ctx, dbgen.ChatFallbackMessageParams{
		OrgID: org, ConversationID: id, MessageSequence: sequence,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	fallback := conversation.CleanAutomaticTitle(text)
	if fallback == "" {
		fallback = "New conversation"
	}
	return fallback, queries.WriteChatFallbackTitle(ctx, dbgen.WriteChatFallbackTitleParams{
		OrgID: org, ConversationID: id, Title: fallback,
	})
}

func (p *Database) ChatTitleIsCurrent(ctx context.Context, org, id uuid.UUID, fallback string) (bool, error) {
	if _, err := p.poolForOrganization(org); err != nil {
		return false, err
	}
	return p.queries.ChatTitleIsCurrent(ctx, dbgen.ChatTitleIsCurrentParams{
		OrgID: org, ConversationID: id, Fallback: fallback,
	})
}

func (p *Database) SetAutomaticChatTitle(ctx context.Context, org, id uuid.UUID, fallback, title string) error {
	if _, err := p.poolForOrganization(org); err != nil {
		return err
	}
	return p.queries.SetAutomaticChatTitle(ctx, dbgen.SetAutomaticChatTitleParams{
		OrgID: org, ConversationID: id, Fallback: fallback, Title: title,
	})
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

func (p *Database) lockConversation(
	ctx context.Context, tx pgx.Tx, organization uuid.UUID, id uuid.UUID,
) error {
	_, err := p.queries.WithTx(tx).LockConversation(ctx, dbgen.LockConversationParams{
		OrgID: organization, ConversationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return conversation.ErrUnknown
	}
	if err != nil {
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
