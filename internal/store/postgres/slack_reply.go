package storage

import (
	"context"
	"encoding/json"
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
	chat, err := queueAgentChat(ctx, queries, org, conversationID, sequence, "")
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

func (p *Database) SlackReplySnapshot(ctx context.Context, org uuid.UUID, reply slack.Reply) (execution.Snapshot, error) {
	if err := requireOrganizationID(org); err != nil {
		return execution.Snapshot{}, err
	}
	row, err := p.queries.GetSlackReplyExecutionSnapshot(ctx, dbgen.GetSlackReplyExecutionSnapshotParams{
		OrgID:             org,
		ReplyID:           reply.ID,
		ClaimToken:        reply.ClaimToken,
		IntegrationID:     reply.Integration,
		ChannelID:         reply.Channel,
		ThreadTs:          reply.Thread,
		DeliveringStatus:  SlackReplyDelivering,
		InterruptedReason: interruptedToolRunReason,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return execution.Snapshot{}, slack.ErrReplyClaimLost
	}
	if err != nil {
		return execution.Snapshot{}, err
	}
	snapshot := execution.Snapshot{
		ExecutionID:     row.ExecutionID,
		ConversationID:  row.ConversationID,
		InvestigationID: uuid.UUID(row.InvestigationID.Bytes),
		Reason:          row.TerminalReason,
		Status:          execution.Status(row.Status),
		LeaseToken:      row.LiveLeaseToken,
	}
	if err := readExecutionSnapshotReply(&snapshot, row.MessageSequence, row.MessageText, row.PendingInput, true); err != nil {
		return execution.Snapshot{}, err
	}
	err = json.Unmarshal(row.Tools, &snapshot.Tools)
	return snapshot, err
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
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	tx, err := p.pool.Begin(ctx)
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
