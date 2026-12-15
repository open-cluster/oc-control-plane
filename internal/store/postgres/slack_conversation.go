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
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func lockSlackInstallation(ctx context.Context, tx pgx.Tx, org, integrationID uuid.UUID, expected *integrations.Installation) error {
	queries := dbgen.New(tx)
	integration, err := queries.LockSlackIntegration(ctx, dbgen.LockSlackIntegrationParams{
		OrgID: org, IntegrationID: integrationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ErrUnknown
	}
	if err != nil {
		return err
	}
	if integration.Disconnected {
		return integrations.ErrDisconnected
	}
	if !integration.Verified {
		return integrations.ErrUnknown
	}
	// A reconnect can replace installation records while the Integration lock is being acquired.
	installed, err := queries.SlackInstallationForBinding(ctx, dbgen.SlackInstallationForBindingParams{
		OrgID: org, IntegrationID: integrationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return integrations.ErrUnknown
	}
	if err != nil {
		return err
	}
	key := integrations.InstallationKey(installed.InstallationKey)
	if !key.Complete() || (expected != nil && (!slices.Equal(key, expected.Key) || installed.Actor != expected.ProviderActorID)) {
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
	pool, err := p.poolAfterOrganizationValidation(organization)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	transaction, err := pool.Begin(ctx)
	if err != nil {
		return SlackMessageOutcome{}, fmt.Errorf("beginning a slack message: %w", err)
	}
	defer func() { _ = transaction.Rollback(ctx) }()
	queries := p.queries.WithTx(transaction)
	if err := lockOrganizationAdmissions(ctx, queries, organization); err != nil {
		return SlackMessageOutcome{}, err
	}
	conversationID, opened, err := bindThread(ctx, queries, organization, said)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	if conversationID == uuid.Nil {
		return SlackMessageOutcome{}, nil
	}
	if err := p.lockConversation(ctx, transaction, organization, conversationID); err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := lockSlackInstallation(ctx, transaction, organization, said.Integration, said.Installation); err != nil {
		return SlackMessageOutcome{}, err
	}
	count, err := queries.RecordSlackDelivery(ctx, dbgen.RecordSlackDeliveryParams{
		OrgID:         organization,
		IntegrationID: said.Integration,
		ContentDigest: said.ContentDigest,
	})
	if err != nil {
		return SlackMessageOutcome{}, fmt.Errorf("recording a Slack delivery: %w", err)
	}
	if count != 1 {
		return SlackMessageOutcome{Duplicate: true}, nil
	}
	if !opened {
		duplicate, err := queries.SlackMessageAlreadyRecorded(ctx, dbgen.SlackMessageAlreadyRecordedParams{
			OrgID:             organization,
			ConversationID:    conversationID,
			ProviderMessageID: said.MessageID,
		})
		if err != nil {
			return SlackMessageOutcome{}, fmt.Errorf("checking the Slack Message identity: %w", err)
		}
		if duplicate {
			return SlackMessageOutcome{Duplicate: true}, nil
		}
	}
	if err := checkConversationQueueCapacity(ctx, queries, organization); err != nil {
		return SlackMessageOutcome{}, err
	}
	now := time.Now().UTC()
	window := conversation.Window{From: now.Add(-conversation.QuestionWindow(conversation.DefaultIncidentWindowLead)), Until: now}
	message, err := insertConversationMessage(ctx, queries, organization, conversationID, conversation.NewMessage{
		Role: conversation.RoleUser, AuthorID: said.AuthorID, AuthorName: said.AuthorName, Text: said.Text,
	}, window, nil, said.MessageID)
	if err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := queueSlackChat(ctx, queries, organization, conversationID, message.Sequence); err != nil {
		return SlackMessageOutcome{}, err
	}
	if err := writeEvent(ctx, queries, audit.Event{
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
	if _, err := p.poolAfterOrganizationValidation(org); err != nil {
		return false, err
	}
	_, err := slackThreadConversation(ctx, p.queries, org, integration, channel, thread)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func slackThreadConversation(ctx context.Context, queries *dbgen.Queries, org, integration uuid.UUID, channel, thread string) (uuid.UUID, error) {
	return queries.BoundSlackConversation(ctx, dbgen.BoundSlackConversationParams{
		OrgID: org, IntegrationID: integration, ChannelID: channel, ThreadTs: thread,
	})
}

func bindThread(
	ctx context.Context, queries *dbgen.Queries,
	organization uuid.UUID, said SlackMessage,
) (uuid.UUID, bool, error) {
	existing, err := slackThreadConversation(ctx, queries, organization, said.Integration, said.Channel, said.Thread)
	switch {
	case err == nil:
		return existing, false, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return uuid.Nil, false, fmt.Errorf("resolving a slack thread: %w", err)
	case said.OnlyBound:
		return uuid.Nil, false, nil
	}

	opened := uuid.New()
	if err := queries.OpenSlackConversation(ctx, dbgen.OpenSlackConversationParams{
		ConversationID: opened,
		OrgID:          organization,
		Title:          said.Subject,
		CreatedBy:      said.AuthorID,
	}); err != nil {
		return uuid.Nil, false, fmt.Errorf("opening a slack conversation: %w", err)
	}
	if err := queries.BindSlackConversation(ctx, dbgen.BindSlackConversationParams{
		ConversationID: opened,
		OrgID:          organization,
		IntegrationID:  said.Integration,
		ChannelID:      said.Channel,
		ThreadTs:       said.Thread,
	}); err != nil {
		return uuid.Nil, false, fmt.Errorf("binding a slack thread: %w", err)
	}
	return opened, true, nil
}
