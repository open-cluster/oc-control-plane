package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

var _ conversation.Store = (*Database)(nil)

func (p *Database) OpenConversation(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	wanted conversation.NewConversation,
) (conversation.Conversation, error) {
	if principal.Organization() != organization {
		return conversation.Conversation{}, ErrNotAMember
	}
	if err := requireOrganizationID(organization); err != nil {
		return conversation.Conversation{}, err
	}
	var result conversation.Conversation
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if wanted.ProjectID != uuid.Nil {
			if wanted.Source != conversation.SourceWeb {
				return conversation.ErrUnknown
			}
			if err := lockOrganizationMemberForProjectChange(ctx, queries, principal, organization, authz.ConversationWrite); err != nil {
				return err
			}
			if _, err := readProject(ctx, queries, principal, organization, wanted.ProjectID); err != nil {
				return err
			}
		}
		opened, err := queries.OpenConversation(ctx, dbgen.OpenConversationParams{
			ConversationID: uuid.New(),
			ProjectID:      pgtype.UUID{Bytes: wanted.ProjectID, Valid: wanted.ProjectID != uuid.Nil},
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
		result.ProjectID = wanted.ProjectID
		return recordMutationAudit(ctx, queries, principal, audit.ActionConversationOpened,
			audit.Target{Kind: audit.TargetConversation, ID: result.ID.String()}, nil)
	})
	if err != nil {
		return conversation.Conversation{}, err
	}
	return result, nil
}

func (p *Database) WebConversation(ctx context.Context, org, id uuid.UUID) (conversation.Conversation, error) {
	if err := requireOrganizationID(org); err != nil {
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

func (p *Database) ConversationDetail(ctx context.Context, who authz.Principal, org, id uuid.UUID) (conversation.Conversation, error) {
	if who.Organization() != org || !who.HavePermission(authz.ConversationRead) {
		return conversation.Conversation{}, ErrNotAMember
	}
	found, err := p.queries.ConversationDetail(ctx, dbgen.ConversationDetailParams{
		Admin:          who.Role() == authz.Admin,
		OrgID:          org,
		UserID:         who.UserID(),
		ConversationID: id,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return conversation.Conversation{}, conversation.ErrUnknown
	}
	if err != nil {
		return conversation.Conversation{}, err
	}
	return conversationDetail(found), nil
}

func conversationDetail(row dbgen.ConversationDetailRow) conversation.Conversation {
	return conversation.Conversation{
		ID:             row.ConversationID,
		IncidentID:     row.IncidentID.Bytes,
		Source:         conversation.Source(row.Source),
		Title:          row.Title,
		CreatedBy:      row.CreatedBy,
		CreatedAt:      row.CreatedAt,
		LastActivityAt: row.LastActivityAt,
		Pinned:         row.Pinned,
		ProjectID:      row.ProjectID.Bytes,
		Archived:       row.Archived,
	}
}

func (p *Database) QueryConversations(
	ctx context.Context, principal authz.Principal, organization uuid.UUID,
	page conversation.Page,
) (conversation.List, error) {
	if principal.Organization() != organization {
		return conversation.List{}, ErrNotAMember
	}
	if err := requireOrganizationID(organization); err != nil {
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
	if page.ProjectID != uuid.Nil {
		if _, err := p.Project(ctx, principal, organization, page.ProjectID); err != nil {
			return conversation.List{}, err
		}
	}
	filters := fmt.Sprintf("%s/%s/%s/%s/%s/%v/%t/%s", organization, principal.UserID(),
		sortScope(sortField, descending), page.Incident, page.ProjectID, optionalBool(page.Pinned), page.Archived, page.Search)
	scope := fmt.Sprintf("%x", sha256.Sum256([]byte(filters)))
	limit := pageLimit(page.Limit)
	cursorAt, cursorID, err := decodeTimeSortCursor(page.After, scope)
	if err != nil {
		return conversation.List{}, conversation.ErrBadCursor
	}

	params := dbgen.ListConversationsParams{
		Admin:      principal.Role() == authz.Admin,
		ProjectID:  pgtype.UUID{Bytes: page.ProjectID, Valid: page.ProjectID != uuid.Nil},
		UserID:     principal.UserID(),
		OrgID:      organization,
		Archived:   page.Archived,
		Pinned:     optionalBool(page.Pinned),
		Search:     page.Search,
		IncidentID: pgtype.UUID{Bytes: page.Incident, Valid: page.Incident != uuid.Nil},
		Descending: descending,
		PageSize:   int32(limit + 1),
	}
	if cursorID != nil {
		params.AfterTime = pgtype.Timestamptz{Time: *cursorAt, Valid: true}
		params.AfterID = pgtype.UUID{Bytes: *cursorID, Valid: true}
	}
	rows, err := p.queries.ListConversations(ctx, params)
	if err != nil {
		return conversation.List{}, fmt.Errorf("listing conversations: %w", err)
	}
	list := conversation.List{Conversations: make([]conversation.Conversation, 0, len(rows))}
	if len(rows) > limit {
		last := rows[limit-1]
		list.Next = encodeTimeSortCursor(scope, last.LastActivityAt, last.ConversationID)
		rows = rows[:limit]
	}
	for _, row := range rows {
		list.Conversations = append(list.Conversations, conversationDetail(dbgen.ConversationDetailRow(row)))
	}
	return list, nil
}

func (p *Database) DeleteConversation(ctx context.Context, principal authz.Principal, org, id uuid.UUID) error {
	if !principal.HavePermission(authz.ConversationWrite) || principal.Organization() != org {
		return ErrNotAMember
	}
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	var changes executionTransitions
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
			if _, _, err := changes.revokeAgentExecution(ctx, queries, org, id, executionID, uuid.Nil); err != nil {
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
		if err := queries.ExpireConversationAttachments(ctx, dbgen.ExpireConversationAttachmentsParams{OrgID: org, Chat: id}); err != nil {
			return err
		}
		if err := queries.DeleteConversationPreferences(ctx, dbgen.DeleteConversationPreferencesParams{OrgID: org, ConversationID: id}); err != nil {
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
	if err == nil {
		changes.record(ctx)
	}
	return err
}

func (p *Database) UpdateConversation(ctx context.Context, who authz.Principal, org, id uuid.UUID, changes conversation.Changes) error {
	if !who.HavePermission(authz.ConversationWrite) || who.Organization() != org {
		return ErrNotAMember
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		target := audit.Target{Kind: audit.TargetConversation, ID: id.String()}
		if changes.SetProject {
			if err := assignProject(ctx, queries, who, id, changes.ProjectID); err != nil {
				return err
			}
			if err := recordMutationAudit(ctx, queries, who, audit.ActionConversationMoved, target, nil); err != nil {
				return err
			}
		}
		if changes.Title == "" {
			return nil
		}
		_, err := queries.RenameConversation(ctx, dbgen.RenameConversationParams{
			OrgID:          org,
			ConversationID: id,
			Title:          changes.Title,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		return recordMutationAudit(ctx, queries, who, audit.ActionConversationRenamed, target, nil)
	})
}

func assignProject(ctx context.Context, queries *dbgen.Queries, who authz.Principal, id, destination uuid.UUID) error {
	if err := lockOrganizationMemberForProjectChange(ctx, queries, who, who.Organization(), authz.ConversationWrite); err != nil {
		return err
	}
	org := who.Organization()
	source, err := queries.LockConversationProject(ctx, dbgen.LockConversationProjectParams{OrgID: org, ConversationID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return conversation.ErrUnknown
	}
	if err != nil {
		return err
	}
	for _, projectID := range []uuid.UUID{source.Bytes, destination} {
		if projectID != uuid.Nil {
			if _, err := readProject(ctx, queries, who, org, projectID); err != nil {
				return err
			}
		}
	}
	return queries.AssignConversationProject(ctx, dbgen.AssignConversationProjectParams{
		OrgID:          org,
		ConversationID: id,
		ProjectID:      pgtype.UUID{Bytes: destination, Valid: destination != uuid.Nil},
	})
}

func (p *Database) PrepareChatTitle(ctx context.Context, org, id uuid.UUID) (string, error) {
	if err := requireOrganizationID(org); err != nil {
		return "", err
	}
	var text string
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		input, err := lockChatTitle(ctx, queries, org, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if input.Title == conversation.FallbackTitle(input.Text) {
			text = input.Text
		}
		return nil
	})
	return text, err
}

func (p *Database) ScheduleChatTitle(ctx context.Context, org, id uuid.UUID) error {
	if p.river == nil {
		return nil
	}
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		input, err := lockChatTitle(ctx, queries, org, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		fallback := conversation.FallbackTitle(input.Text)
		if input.Title == "" {
			if err := queries.SetAutomaticChatTitle(ctx, dbgen.SetAutomaticChatTitleParams{
				OrgID:          org,
				ConversationID: id,
				Fallback:       input.Title,
				Title:          fallback,
			}); err != nil {
				return err
			}
		} else if input.Title != fallback {
			return nil
		}
		_, err = p.river.InsertTx(ctx, tx, ChatTitleJob{OrgID: org, ConversationID: id}, nil)
		return err
	})
}

func (p *Database) SetAutomaticChatTitle(ctx context.Context, org, id uuid.UUID, fallback, title string) error {
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		input, err := lockChatTitle(ctx, queries, org, id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if input.Title != fallback {
			return nil
		}
		return queries.SetAutomaticChatTitle(ctx, dbgen.SetAutomaticChatTitleParams{
			OrgID:          org,
			ConversationID: id,
			Fallback:       fallback,
			Title:          title,
		})
	})
}

func lockChatTitle(ctx context.Context, queries *dbgen.Queries, org, id uuid.UUID) (dbgen.LockChatTitleInputRow, error) {
	input, err := queries.LockChatTitleInput(ctx, dbgen.LockChatTitleInputParams{
		OrgID:          org,
		ConversationID: id,
	})
	if err != nil {
		return dbgen.LockChatTitleInputRow{}, err
	}
	if err := authorizeAgentActor(ctx, queries, org, authz.ConversationWrite, input.AuthorID); err != nil {
		return dbgen.LockChatTitleInputRow{}, err
	}
	return input, nil
}

func insertConversationMessage(
	ctx context.Context, queries *dbgen.Queries, organization, id uuid.UUID,
	input conversation.NewMessage, window conversation.Window, clientMessageID *uuid.UUID, providerMessageID string,
) (conversation.Message, error) {
	var clientID pgtype.UUID
	if clientMessageID != nil {
		clientID = pgtype.UUID{Bytes: *clientMessageID, Valid: true}
	}
	row, err := queries.InsertConversationMessage(ctx, dbgen.InsertConversationMessageParams{
		OrgID: organization, ConversationID: id, Role: int16(input.Role),
		AuthorID: input.AuthorID, AuthorName: input.AuthorName, Text: input.Text,
		OpenuiLang:      input.OpenUILang,
		WindowFrom:      pgtype.Timestamptz{Time: window.From, Valid: true},
		WindowUntil:     pgtype.Timestamptz{Time: window.Until, Valid: true},
		ClientMessageID: clientID, ProviderMessageID: providerMessageID,
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.ConstraintName == "conversation_message_client_id_unique" {
			return conversation.Message{}, conversation.ErrClientMessageConflict
		}
		return conversation.Message{}, fmt.Errorf("appending a Message: %w", err)
	}
	if err := queries.TouchConversation(ctx, dbgen.TouchConversationParams{
		OrgID: organization, ConversationID: id,
	}); err != nil {
		return conversation.Message{}, fmt.Errorf("stamping a Conversation: %w", err)
	}
	return conversationMessageFromRow(dbgen.AcceptedConversationMessageRow(row)), nil
}

func conversationMessageFromRow(row dbgen.AcceptedConversationMessageRow) conversation.Message {
	return conversation.Message{
		Sequence: row.Sequence, Role: conversation.Role(row.Role), AuthorID: row.AuthorID, AuthorName: row.AuthorName,
		Text: row.Text, SourceReference: row.SourceReference,
		CreatedAt: row.CreatedAt, WindowFrom: row.WindowFrom, WindowUntil: row.WindowUntil,
	}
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

const maxQueuedMessages = 100

func lockOrganizationAdmissions(ctx context.Context, queries *dbgen.Queries, org uuid.UUID) error {
	if err := queries.LockOrganizationAdmissions(ctx, org); err != nil {
		return fmt.Errorf("locking Organization work admission: %w", err)
	}
	return nil
}

func checkConversationQueueCapacity(ctx context.Context, queries *dbgen.Queries, organization uuid.UUID) error {
	queued, err := queries.CountQueuedConversationExecutions(ctx, organization)
	if err != nil {
		return fmt.Errorf("counting queued Messages: %w", err)
	}
	if queued >= maxQueuedMessages {
		return conversation.ErrQueueFull
	}
	return nil
}
