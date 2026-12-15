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
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

const (
	SlackReplyPending    = 1
	SlackReplyDelivering = 2
	SlackReplyDelivered  = 3
	SlackReplyFailed     = 4
)

func queueSlackChat(ctx context.Context, queries *dbgen.Queries, org, conversationID uuid.UUID, sequence int64) error {
	chat, err := queueAgentChat(ctx, queries, org, conversationID, sequence)
	if err != nil {
		return err
	}
	return queries.QueueSlackReply(ctx, dbgen.QueueSlackReplyParams{
		OrgID: org, ReplyID: chat.ID, ConversationID: conversationID,
	})
}

func (p *Database) ClaimSlackReplies(
	ctx context.Context, limit int, lease time.Duration,
) ([]slack.Reply, error) {
	rows, err := p.queries.ClaimSlackReplies(ctx, dbgen.ClaimSlackRepliesParams{
		DeliveringStatus: SlackReplyDelivering,
		LeaseDuration:    lease.String(),
		PendingStatus:    SlackReplyPending,
		BatchSize:        int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("claiming slack replies: %w", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	claimed := make([]slack.Reply, 0, len(rows))
	for _, row := range rows {
		if !row.LeaseOwner.Valid || !row.LeasedUntil.Valid || row.LeasedUntil.InfinityModifier != pgtype.Finite {
			return nil, errors.New("claiming slack replies: invalid lease")
		}
		claimed = append(claimed, slack.Reply{
			ID:              row.ReplyID,
			Organization:    row.OrgID,
			Integration:     row.IntegrationID,
			Channel:         row.ChannelID,
			Thread:          row.ThreadTs,
			MessageTS:       row.StreamTs,
			Attempts:        int(row.Attempts),
			ClaimToken:      uuid.UUID(row.LeaseOwner.Bytes),
			LeaseExpiresAt:  row.LeasedUntil.Time,
			DeliveredDigest: row.DeliveredDigest,
			PostingStarted:  row.PostingStarted,
		})
	}
	return claimed, nil
}

func (p *Database) BeginSlackReplyPost(ctx context.Context, org, id, owner uuid.UUID) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(queries *dbgen.Queries) error {
		count, err := queries.BeginSlackReplyPost(ctx, dbgen.BeginSlackReplyPostParams{OrgID: org, ReplyID: id})
		if err == nil && count != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

func (p *Database) AdvanceSlackReply(ctx context.Context, org, id, owner uuid.UUID, messageTS string, digest []byte) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(queries *dbgen.Queries) error {
		count, err := queries.AdvanceSlackReply(ctx, dbgen.AdvanceSlackReplyParams{
			OrgID:           org,
			ReplyID:         id,
			MessageTs:       messageTS,
			DeliveredDigest: digest,
		})
		if err == nil && count != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

const slackReplySnapshotQuery = `
	SELECT e.execution_id, r.conversation_id, e.investigation_id,
	       ` + snapshotExecutionStatus + `,
	       CASE WHEN ` + activeSnapshotLease + ` THEN e.lease_token END,
	       m.sequence, m.text,
	       activity.tools,
	       CASE WHEN e.status = 'needs_input' THEN jsonb_build_object('occurrenceId', e.pending_input -> 'occurrenceId') END, 0::bigint
	  FROM slack_reply r
	  JOIN slack_conversation s USING (org_id, conversation_id)
	  JOIN conversation c USING (org_id, conversation_id)
	  JOIN integration provider ON provider.org_id = s.org_id AND provider.integration_id = s.integration_id
	  JOIN integration_installation installed ON installed.org_id = provider.org_id
	       AND installed.integration_id = provider.integration_id AND installed.provider = 'slack'
	  JOIN agent_execution e ON e.org_id = r.org_id AND e.conversation_id = r.conversation_id
	       AND e.execution_id = r.execution_id
	  LEFT JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
	       AND m.sequence = e.reply_message_sequence AND m.role = 2 AND e.status = 'completed'` + snapshotTools + `
	       WHERE r.org_id = e.org_id AND r.execution_id = e.execution_id` + snapshotToolLimit + `
	 WHERE r.org_id = $1 AND r.reply_id = $2 AND r.lease_owner = $3 AND r.leased_until > clock_timestamp()
	   AND c.source = 'slack' AND c.deleted_at IS NULL AND s.integration_id = $4 AND s.channel_id = $5 AND s.thread_ts = $6
	   AND r.status = $7 AND NOT provider.disconnected AND provider.verification_status = 'verified'
	   AND provider.verified_at IS NOT NULL`

func (p *Database) SlackReplySnapshot(ctx context.Context, org uuid.UUID, reply slack.Reply) (execution.Snapshot, error) {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return execution.Snapshot{}, err
	}
	return readExecutionSnapshot(pool.QueryRow(ctx, slackReplySnapshotQuery, org, reply.ID,
		reply.ClaimToken, reply.Integration, reply.Channel, reply.Thread, SlackReplyDelivering), slack.ErrReplyClaimLost, true)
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
	return p.withSlackReplyClaim(ctx, org, id, owner, func(queries *dbgen.Queries) error {
		count, err := queries.CompleteSlackReply(ctx, dbgen.CompleteSlackReplyParams{
			OrgID: org, ReplyID: id, DeliveredStatus: SlackReplyDelivered,
		})
		if err == nil && count != 1 {
			return slack.ErrReplyClaimLost
		}
		return err
	})
}

func (p *Database) RetrySlackReply(
	ctx context.Context, org, id, owner uuid.UUID,
	at time.Time, note string, giveUp bool,
) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(queries *dbgen.Queries) error {
		status := int16(SlackReplyPending)
		if giveUp {
			status = SlackReplyFailed
		}
		if err := queries.RetrySlackReply(ctx, dbgen.RetrySlackReplyParams{
			OrgID:         org,
			ReplyID:       id,
			Status:        status,
			NextAttemptAt: at.UTC(),
			Note:          note,
		}); err != nil {
			return fmt.Errorf("rescheduling a slack reply: %w", err)
		}
		return nil
	})
}

func (p *Database) ReleaseSlackReply(ctx context.Context, org uuid.UUID, id, owner uuid.UUID, at time.Time) error {
	return p.withSlackReplyClaim(ctx, org, id, owner, func(queries *dbgen.Queries) error {
		return queries.ReleaseSlackReply(ctx, dbgen.ReleaseSlackReplyParams{
			OrgID:         org,
			ReplyID:       id,
			PendingStatus: SlackReplyPending,
			NextAttemptAt: at.UTC(),
		})
	})
}

func (p *Database) withSlackReplyClaim(
	ctx context.Context, org uuid.UUID, id, owner uuid.UUID,
	write func(*dbgen.Queries) error,
) error {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	queries := p.queries.WithTx(tx)
	_, err = queries.LockSlackReply(ctx, dbgen.LockSlackReplyParams{OrgID: org, ReplyID: id})
	if errors.Is(err, pgx.ErrNoRows) {
		return slack.ErrReplyClaimLost
	}
	if err != nil {
		return fmt.Errorf("locking a slack reply: %w", err)
	}
	// Check expiry after locking because the wait may outlive the claim.
	owned, err := queries.SlackReplyClaimIsCurrent(ctx, dbgen.SlackReplyClaimIsCurrentParams{
		OrgID:            org,
		ReplyID:          id,
		LeaseOwner:       owner,
		DeliveringStatus: SlackReplyDelivering,
	})
	if err != nil {
		return err
	}
	if !owned {
		return slack.ErrReplyClaimLost
	}
	if err = write(queries); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
