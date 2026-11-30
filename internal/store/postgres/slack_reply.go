package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
)

const (
	SlackReplyPending    = 1
	SlackReplyDelivering = 2
	SlackReplyDelivered  = 3
	SlackReplyFailed     = 4
)

func queueSlackChat(ctx context.Context, tx pgx.Tx, org, conversationID uuid.UUID, sequence int64) error {
	chat, err := queueAgentChat(ctx, tx, org, conversationID, sequence)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO slack_reply (org_id, reply_id, execution_id, conversation_id, updated_at)
		VALUES ($1, $2, $2, $3, now())`, org, chat.ID, conversationID)
	return err
}

func (p *Database) ClaimSlackReplies(
	ctx context.Context, limit int, lease time.Duration,
) ([]slack.Reply, error) {
	rows, err := p.pool.Query(ctx, `
		WITH claimed AS (
			UPDATE slack_reply
			   SET status       = $1,
			       lease_owner  = gen_random_uuid(),
			       leased_until = now() + $2::interval,
			       updated_at   = now()
			 WHERE status IN ($3, $1) AND (org_id, reply_id) IN (
			       SELECT org_id, reply_id
			         FROM slack_reply
			        WHERE status IN ($3, $1)
			          AND next_attempt_at <= now()
			          AND EXISTS (SELECT 1 FROM slack_conversation conversation JOIN integration
			                       ON integration.org_id = conversation.org_id
			                      AND integration.integration_id = conversation.integration_id
			                      WHERE conversation.org_id = slack_reply.org_id
			                        AND conversation.conversation_id = slack_reply.conversation_id
			                        AND NOT integration.disconnected AND integration.verification_status = 'verified'
			                        AND integration.verified_at IS NOT NULL
			                        AND EXISTS (SELECT 1 FROM integration_installation installed
			                            WHERE installed.org_id = integration.org_id
			                              AND installed.integration_id = integration.integration_id
			                              AND installed.provider = 'slack'))
			          AND (investigation_id IS NULL OR EXISTS (SELECT 1 FROM investigation legacy
			                   WHERE legacy.org_id = slack_reply.org_id AND legacy.investigation_id = slack_reply.investigation_id
			                     AND legacy.status <> 1))
			          AND (leased_until IS NULL OR leased_until < now())
			        ORDER BY next_attempt_at, reply_id
			        LIMIT $4
			          FOR UPDATE SKIP LOCKED)
			RETURNING reply_id, org_id, conversation_id,
			          stream_ts, native, attempts, lease_owner, leased_until, delivered_digest, posting_started
		)
		SELECT c.reply_id, c.org_id, s.integration_id, c.conversation_id,
		       s.channel_id, s.thread_ts, c.stream_ts, c.native,
		       c.attempts, c.lease_owner, c.leased_until, c.delivered_digest, c.posting_started
		FROM claimed c JOIN slack_conversation s
		  ON s.org_id = c.org_id AND s.conversation_id = c.conversation_id`,
		SlackReplyDelivering, lease.String(), SlackReplyPending, limit)
	if err != nil {
		return nil, fmt.Errorf("claiming slack replies: %w", err)
	}
	defer rows.Close()
	var claimed []slack.Reply
	for rows.Next() {
		var one slack.Reply
		if err := rows.Scan(&one.ID, &one.Organization, &one.Integration,
			&one.Conversation, &one.Stream.Channel, &one.Stream.Thread,
			&one.Stream.TS, &one.Stream.Native,
			&one.Attempts, &one.ClaimToken, &one.LeaseExpiresAt, &one.DeliveredDigest, &one.PostingStarted); err != nil {
			return nil, fmt.Errorf("scanning a slack reply: %w", err)
		}
		claimed = append(claimed, one)
	}
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("claiming slack replies: %w", err)
	}
	return claimed, nil
}

func (p *Database) BeginSlackReplyPost(ctx context.Context, org, id, owner uuid.UUID) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE slack_reply SET posting_started = true, updated_at = now()
			WHERE org_id = $1 AND reply_id = $2 AND stream_ts = '' AND NOT posting_started`, org, id)
		if err == nil && tag.RowsAffected() != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

func (p *Database) AdvanceSlackReply(ctx context.Context, org, id, owner uuid.UUID, messageTS string, digest []byte) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE slack_reply SET stream_ts = $3, native = false, delivered_digest = $4,
			posting_started = false, attempts = 0, note = '', updated_at = now()
			WHERE org_id = $1 AND reply_id = $2 AND $3 <> ''
			  AND (stream_ts = $3 OR (stream_ts = '' AND posting_started))`, org, id, messageTS, digest)
		if err == nil && tag.RowsAffected() != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

const slackReplySnapshotQuery = `
	SELECT e.execution_id, r.conversation_id, r.investigation_id,
	       CASE i.status WHEN 1 THEN 'running' WHEN 2 THEN 'completed' WHEN 3 THEN 'failed' WHEN 4 THEN 'cancelled'
	            ELSE ` + snapshotExecutionStatus + ` END,
	       CASE WHEN ` + activeSnapshotLease + ` THEN e.draft_text END,
	       CASE WHEN i.status = 2 THEN 0 ELSE m.sequence END,
	       CASE WHEN i.status = 2 THEN i.conclusion->>'summary' ELSE m.text END,
	       activity.tools,
	       CASE WHEN e.status = 'needs_input' THEN jsonb_build_object('occurrenceId', e.pending_input -> 'occurrenceId') END
	  FROM slack_reply r
	  JOIN slack_conversation s USING (org_id, conversation_id)
	  JOIN conversation c USING (org_id, conversation_id)
	  JOIN integration provider ON provider.org_id = s.org_id AND provider.integration_id = s.integration_id
	  JOIN integration_installation installed ON installed.org_id = provider.org_id
	       AND installed.integration_id = provider.integration_id AND installed.provider = 'slack'
	  LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.conversation_id = r.conversation_id
	       AND e.execution_id = r.execution_id
	  LEFT JOIN investigation i ON i.org_id = r.org_id AND i.conversation_id = r.conversation_id
	       AND i.investigation_id = r.investigation_id
	  LEFT JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
	       AND m.sequence = e.reply_message_sequence AND m.role = 2 AND e.status = 'completed'` + snapshotTools + `
	       WHERE r.org_id = e.org_id AND r.execution_id = e.execution_id` + snapshotToolLimit + `
	 WHERE r.org_id = $1 AND r.reply_id = $2 AND r.lease_owner = $3 AND r.leased_until > clock_timestamp()
	   AND c.source = 'slack' AND c.deleted_at IS NULL AND s.integration_id = $4 AND s.channel_id = $5 AND s.thread_ts = $6
	   AND r.status = $7 AND NOT provider.disconnected AND provider.verification_status = 'verified'
	   AND provider.verified_at IS NOT NULL`

func (p *Database) SlackReplySnapshot(ctx context.Context, org uuid.UUID, reply slack.Reply) (execution.Snapshot, error) {
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return execution.Snapshot{}, err
	}
	return readExecutionSnapshot(pool.QueryRow(ctx, slackReplySnapshotQuery, org, reply.ID,
		reply.ClaimToken, reply.Integration, reply.Stream.Channel, reply.Stream.Thread, SlackReplyDelivering), slack.ErrReplyClaimLost, true)
}

func (p *Database) RecordCollaborationWrite(
	ctx context.Context, organization uuid.UUID,
	integration uuid.UUID, where string,
) error {
	return p.RecordEvent(ctx, organization, audit.Event{
		Organization: organization.String(),
		Actor:        audit.System("control-plane"),
		Action:       audit.ActionCollaborationReplied,
		Target:       audit.Target{Kind: audit.TargetIntegration, ID: integration.String()},
		Outcome:      audit.OutcomeAllowed,
		Detail:       audit.Detail{"surface": "slack", "channel": where},
	})
}

func (p *Database) CompleteSlackReply(
	ctx context.Context, org, id, owner uuid.UUID,
) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE slack_reply
			SET status = $3, leased_until = NULL, lease_owner = NULL, updated_at = now()
			WHERE org_id = $1 AND reply_id = $2 AND stream_ts <> '' AND delivered_digest IS NOT NULL`,
			org, id, SlackReplyDelivered)
		if err == nil && tag.RowsAffected() != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

func (p *Database) RetrySlackReply(
	ctx context.Context, org, id, owner uuid.UUID,
	at time.Time, note string, giveUp bool,
) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(tx pgx.Tx) error {
		status := SlackReplyPending
		if giveUp {
			status = SlackReplyFailed
		}
		if _, err := tx.Exec(ctx, `
		UPDATE slack_reply
		   SET status          = $3,
		       attempts        = attempts + 1,
                   posting_started = false,
		       next_attempt_at = $4,
		       note            = $5,
		       leased_until    = NULL,
		       lease_owner     = NULL,
		       updated_at      = now()
	 WHERE org_id = $1 AND reply_id = $2`,
			org, id, status, at.UTC(), note); err != nil {
			return fmt.Errorf("rescheduling a slack reply: %w", err)
		}
		return nil
	})
}

func (p *Database) ReleaseSlackReply(ctx context.Context, org uuid.UUID, id, owner uuid.UUID, at time.Time) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE slack_reply SET status = $3, lease_owner = NULL,
			leased_until = NULL, next_attempt_at = $4, updated_at = now()
			WHERE org_id = $1 AND reply_id = $2`, org, id, SlackReplyPending, at.UTC())
		return err
	})
}

func (p *Database) withSlackReplyClaim(
	ctx context.Context, org uuid.UUID, id, owner uuid.UUID,
	write func(pgx.Tx) error,
) error {
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var locked uuid.UUID
	err = tx.QueryRow(ctx, `SELECT reply_id FROM slack_reply
		WHERE org_id = $1 AND reply_id = $2 FOR UPDATE`, org, id).Scan(&locked)
	if errors.Is(err, pgx.ErrNoRows) {
		return slack.ErrReplyClaimLost
	}
	if err != nil {
		return fmt.Errorf("locking a slack reply: %w", err)
	}
	// Check expiry after locking because the wait may outlive the claim.
	var owned bool
	if err = tx.QueryRow(ctx, `SELECT COALESCE(status = $4 AND lease_owner = $3
		AND leased_until > clock_timestamp(), false) FROM slack_reply
		WHERE org_id = $1 AND reply_id = $2`, org, id, owner, SlackReplyDelivering).Scan(&owned); err != nil {
		return err
	}
	if !owned {
		return slack.ErrReplyClaimLost
	}
	if err = write(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
