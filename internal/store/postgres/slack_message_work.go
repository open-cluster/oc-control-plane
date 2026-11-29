package storage

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
)

var ErrSlackMessageRecoveryUnavailable = errors.New("slack message work is not recoverable")

// RecoverSlackMessage admits eligible terminal intake left behind by the legacy worker.
func (d *Database) RecoverSlackMessage(
	ctx context.Context, principal authz.Principal, org, conversationID uuid.UUID, sequence int64,
) error {
	_, err := audited(ctx, d, principal, org, audit.ActionSlackMessageRecovered,
		func(ctx context.Context, tx pgx.Tx) (struct{}, audit.Target, audit.Detail, error) {
			target := audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()}
			if err := lockOrganizationAdmissions(ctx, tx, org); err != nil {
				return struct{}{}, target, nil, err
			}
			if err := lockConversation(ctx, tx, org, conversationID); err != nil {
				return struct{}{}, target, nil, err
			}
			var integrationID uuid.UUID
			err := tx.QueryRow(ctx, recoverableSlackMessage, org, conversationID, sequence).Scan(&integrationID)
			if err != nil {
				return struct{}{}, target, nil, err
			}
			if err := lockSlackInstallation(ctx, tx, org, integrationID, nil); err != nil {
				return struct{}{}, target, nil, err
			}
			if err := checkConversationQueueCapacity(ctx, tx, org); err != nil {
				return struct{}{}, target, nil, err
			}
			if _, err := queueAgentChat(ctx, tx, org, conversationID, sequence); err != nil {
				return struct{}{}, target, nil, err
			}
			// Keep the terminal receipt and diagnostics for historical provenance.
			details := audit.Detail{"integrationId": integrationID.String(), "messageSequence": sequence}
			return struct{}{}, target, details, nil
		})
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, conversation.ErrUnknown) ||
		errors.Is(err, integrations.ErrUnknown) || errors.Is(err, integrations.ErrDisconnected) {
		return ErrSlackMessageRecoveryUnavailable
	}
	return err
}

const recoverableSlackMessage = `
	SELECT w.integration_id FROM slack_message_work w
	JOIN webhook_delivery d USING (org_id, integration_id, delivery_id)
	JOIN slack_conversation s USING (org_id, conversation_id, integration_id)
	JOIN conversation c USING (org_id, conversation_id)
	JOIN conversation_message m
	  ON m.org_id = w.org_id AND m.conversation_id = w.conversation_id AND m.sequence = w.message_sequence
	WHERE w.org_id = $1 AND w.conversation_id = $2 AND w.message_sequence = $3 AND w.status = 4
	  AND c.source = 'slack' AND c.deleted_at IS NULL AND s.channel_id <> '' AND s.thread_ts <> ''
	  AND m.role = 1 AND btrim(m.author_id) <> '' AND btrim(m.provider_message_id) <> ''
	  AND m.investigation_id IS NULL AND m.client_message_id IS NULL
	  AND NOT EXISTS (
	      SELECT 1 FROM conversation_message prior
	      LEFT JOIN agent_execution e ON e.org_id = prior.org_id AND e.conversation_id = prior.conversation_id
	         AND e.message_sequence = prior.sequence
	      WHERE prior.org_id = m.org_id AND prior.conversation_id = m.conversation_id AND prior.role = 1
	        AND ((prior.provider_message_id = m.provider_message_id
	              AND (prior.investigation_id IS NOT NULL OR e.execution_id IS NOT NULL))
	             OR (prior.sequence > m.sequence AND e.started_at IS NOT NULL)))
	ORDER BY w.created_at LIMIT 1`
