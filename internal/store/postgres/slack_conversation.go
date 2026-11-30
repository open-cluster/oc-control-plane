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
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
)

func lockSlackInstallation(ctx context.Context, tx pgx.Tx, org, integrationID uuid.UUID, expected *integrations.Installation) error {
	var disconnected, verified bool
	err := tx.QueryRow(ctx, `SELECT disconnected, coalesce(verification_status = 'verified' AND verified_at IS NOT NULL, false)
		FROM integration WHERE org_id = $1 AND integration_id = $2 AND provider = 'slack' FOR SHARE`, org, integrationID).
		Scan(&disconnected, &verified)
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ErrUnknown
	}
	if err != nil {
		return err
	}
	if disconnected {
		return integrations.ErrDisconnected
	}
	if !verified {
		return integrations.ErrUnknown
	}
	// A reconnect can replace installation records while the Integration lock is being acquired.
	var key integrations.InstallationKey
	var actor string
	err = tx.QueryRow(ctx, `SELECT installation_key, coalesce(provider_actor_id, '')
		FROM integration_installation WHERE org_id = $1 AND integration_id = $2 AND provider = 'slack'`, org, integrationID).
		Scan(&key, &actor)
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ErrUnknown
	}
	if err != nil {
		return err
	}
	if !key.Complete() || (expected != nil && (!slices.Equal(key, expected.Key) || actor != expected.ProviderActorID)) {
		return integrations.ErrUnknown
	}
	return nil
}

type SlackMessage struct {
	Integration   uuid.UUID
	Installation  *integrations.Installation
	ContentDigest []byte
	Channel       string
	Thread        string
	MessageID     string
	Subject       string
	AuthorID      string
	AuthorName    string
	Text          string
	OnlyBound     bool
	RequestID     string
}

type SlackMessageOutcome struct {
	Duplicate    bool
	Conversation uuid.UUID
	Opened       bool
}

func (p *Database) RecordSlackMessage(
	ctx context.Context, organization uuid.UUID, said SlackMessage,
) (SlackMessageOutcome, error) {
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	transaction, err := pool.Begin(ctx)
	if err != nil {
		return SlackMessageOutcome{}, fmt.Errorf("beginning a slack message: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()
	if err := lockOrganizationAdmissions(ctx, transaction, organization); err != nil {
		return SlackMessageOutcome{}, err
	}
	conversationID, opened, err := bindThread(ctx, transaction, organization, said)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	if conversationID == uuid.Nil {
		return SlackMessageOutcome{}, nil
	}
	if err := lockConversation(ctx, transaction, organization, conversationID); err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := lockSlackInstallation(ctx, transaction, organization, said.Integration, said.Installation); err != nil {
		return SlackMessageOutcome{}, err
	}
	tag, err := transaction.Exec(ctx, `
		INSERT INTO webhook_delivery (delivery_id, org_id, integration_id, content_digest, provider_identity, lifecycle_phase)
		VALUES (gen_random_uuid(), $1, $2, $3, encode($3, 'hex'), '')
		ON CONFLICT (integration_id, provider_identity, lifecycle_phase) DO NOTHING`,
		organization, said.Integration, said.ContentDigest)
	if err != nil {
		return SlackMessageOutcome{}, fmt.Errorf("recording a Slack delivery: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return SlackMessageOutcome{Duplicate: true}, nil
	}
	if !opened {
		var duplicate bool
		if err := transaction.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM conversation_message
			 WHERE org_id = $1 AND conversation_id = $2 AND role = 1 AND provider_message_id = $3)`,
			organization, conversationID, said.MessageID).Scan(&duplicate); err != nil {
			return SlackMessageOutcome{}, fmt.Errorf("checking the Slack Message identity: %w", err)
		}
		if duplicate {
			return SlackMessageOutcome{Duplicate: true}, nil
		}
	}
	if err := checkConversationQueueCapacity(ctx, transaction, organization); err != nil {
		return SlackMessageOutcome{}, err
	}
	now := time.Now().UTC()
	window := conversation.Window{From: now.Add(-conversation.QuestionWindow(conversation.DefaultIncidentWindowLead)), Until: now}
	message, err := insertConversationMessage(ctx, transaction, organization, conversationID, conversation.NewMessage{
		Role: conversation.RoleUser, AuthorID: said.AuthorID, AuthorName: said.AuthorName, Text: said.Text,
	}, window, nil, said.MessageID)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	if _, err := queueAgentChat(ctx, transaction, organization, conversationID, message.Sequence); err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := writeEvent(ctx, transaction, audit.Event{
		Organization: organization.String(), Actor: audit.System("Slack"), Action: audit.ActionConversationMessage,
		Target: audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()}, Outcome: audit.OutcomeAllowed,
		RequestID: said.RequestID, Detail: audit.Detail{"sequence": message.Sequence, "integrationId": said.Integration.String()},
	}); err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := transaction.Commit(ctx); err != nil {
		return SlackMessageOutcome{}, fmt.Errorf("committing a slack message: %w", err)
	}
	return SlackMessageOutcome{Conversation: conversationID, Opened: opened}, nil
}

func (p *Database) SlackThreadBound(ctx context.Context, org, integration uuid.UUID, channel, thread string) (bool, error) {
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return false, err
	}
	_, err = slackThreadConversation(ctx, pool, org, integration, channel, thread)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func slackThreadConversation(ctx context.Context, query querier, org, integration uuid.UUID, channel, thread string) (uuid.UUID, error) {
	var id uuid.UUID
	err := query.QueryRow(ctx, `SELECT s.conversation_id FROM slack_conversation s
		JOIN conversation c USING (org_id, conversation_id)
		WHERE s.org_id = $1 AND s.integration_id = $2 AND s.channel_id = $3 AND s.thread_ts = $4
		  AND c.source = 'slack' AND c.deleted_at IS NULL`, org, integration, channel, thread).Scan(&id)
	return id, err
}

func bindThread(
	ctx context.Context, transaction pgx.Tx,
	organization uuid.UUID, said SlackMessage,
) (uuid.UUID, bool, error) {
	existing, err := slackThreadConversation(ctx, transaction, organization, said.Integration, said.Channel, said.Thread)
	switch {
	case err == nil:
		return existing, false, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return uuid.Nil, false, fmt.Errorf("resolving a slack thread: %w", err)
	case said.OnlyBound:
		return uuid.Nil, false, nil
	}

	opened := uuid.New()
	if _, err := transaction.Exec(ctx, `
		INSERT INTO conversation (conversation_id, org_id, source, title, created_by)
		VALUES ($1, $2, $3, $4, $5)`,
		opened, organization, string(conversation.SourceSlack),
		said.Subject, said.AuthorID); err != nil {
		return uuid.Nil, false, fmt.Errorf("opening a slack conversation: %w", err)
	}
	_, err = transaction.Exec(ctx, `
		INSERT INTO slack_conversation
			(conversation_id, org_id, integration_id, channel_id, thread_ts)
		VALUES ($1, $2, $3, $4, $5)`,
		opened, organization, said.Integration, said.Channel, said.Thread)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("binding a slack thread: %w", err)
	}
	return opened, true, nil
}

func (p *Database) UnnamedSlackAuthors(
	ctx context.Context, organization uuid.UUID, conversationID uuid.UUID,
) ([]string, error) {
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return nil, err
	}
	rows, err := pool.Query(ctx, `
		SELECT DISTINCT author_id
		  FROM conversation_message
		 WHERE org_id = $1 AND conversation_id = $2
		   AND role = $3 AND author_id <> '' AND author_name = author_id`,
		organization, conversationID, int16(conversation.RoleUser))
	if err != nil {
		return nil, fmt.Errorf("reading unnamed slack authors: %w", err)
	}
	defer rows.Close()

	var unnamed []string
	for rows.Next() {
		var author string
		if err := rows.Scan(&author); err != nil {
			return nil, fmt.Errorf("scanning an unnamed slack author: %w", err)
		}
		unnamed = append(unnamed, author)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading unnamed slack authors: %w", err)
	}
	return unnamed, nil
}

func (p *Database) NameSlackAuthor(
	ctx context.Context, organization uuid.UUID, conversationID uuid.UUID,
	author, name string,
) error {
	if name == "" || name == author {
		return nil
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `
		UPDATE conversation_message
		   SET author_name = $4
		 WHERE org_id = $1 AND conversation_id = $2
		   AND role = $5 AND author_id = $3`,
		organization, conversationID, author,
		conversation.Bounded(name, conversation.MaxAuthorNameLength),
		int16(conversation.RoleUser)); err != nil {
		return fmt.Errorf("naming a slack author: %w", err)
	}
	return nil
}
