package storage

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) ChatExecutionSnapshot(ctx context.Context, viewer authz.Principal, org, conversationID, executionID uuid.UUID) (execution.Snapshot, error) {
	if err := requireOrganizationID(org); err != nil {
		return execution.Snapshot{}, err
	}
	if viewer.Organization() != org {
		viewer = authz.Principal{}
	}
	return readChatExecutionSnapshot(ctx, p.queries, viewer, org, conversationID, executionID)
}

func readChatExecutionSnapshot(ctx context.Context, queries *dbgen.Queries, viewer authz.Principal, org, conversationID, executionID uuid.UUID) (execution.Snapshot, error) {
	_, maximum := session.Lifetimes()
	row, err := queries.GetChatExecutionSnapshot(ctx, dbgen.GetChatExecutionSnapshotParams{
		OrgID:             org,
		ConversationID:    conversationID,
		ExecutionID:       executionID,
		ViewerID:          viewer.UserID(),
		SessionID:         viewer.SessionID(),
		SessionLifetime:   sessionInterval(maximum),
		InterruptedReason: interruptedToolRunReason,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return execution.Snapshot{}, conversation.ErrUnknown
	}
	if err != nil {
		return execution.Snapshot{}, err
	}
	snapshot := execution.Snapshot{
		ContentFormat:    row.ReplyFormat,
		ExecutionID:      row.ExecutionID,
		ConversationID:   row.ConversationID,
		Status:           execution.Status(row.Status),
		LeaseToken:       row.LiveLeaseToken,
		Reason:           row.TerminalReason,
		Usage:            execution.Usage{InputTokens: row.InputTokens, OutputTokens: row.OutputTokens},
		SteeringRevision: row.SteeringRevision,
	}
	err = readExecutionSnapshotReply(&snapshot, row.MessageSequence, row.MessageText, row.PendingInput, false)
	if err != nil {
		return execution.Snapshot{}, err
	}
	if snapshot.Message != nil && row.OpenuiLang != "" {
		snapshot.Message.Text = row.OpenuiLang
		snapshot.Message.ContentFormat = execution.OpenUIFormat
	}
	err = json.Unmarshal(row.Tools, &snapshot.Tools)
	return snapshot, err
}

func (p *Database) InvestigationExecutionSnapshot(ctx context.Context, org, id uuid.UUID) (execution.Snapshot, error) {
	if err := requireOrganizationID(org); err != nil {
		return execution.Snapshot{}, err
	}
	row, err := p.queries.GetInvestigationExecutionSnapshot(ctx, dbgen.GetInvestigationExecutionSnapshotParams{
		OrgID: org, InvestigationID: id, InterruptedReason: interruptedToolRunReason,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return execution.Snapshot{}, investigation.ErrUnknown
	}
	if err != nil {
		return execution.Snapshot{}, err
	}
	snapshot := execution.Snapshot{
		ExecutionID:     uuid.UUID(row.ExecutionID.Bytes),
		ConversationID:  row.ConversationID,
		InvestigationID: row.InvestigationID,
		Reason:          row.TerminalReason,
		Usage:           execution.Usage{InputTokens: row.InputTokens, OutputTokens: row.OutputTokens},
		Status:          execution.Status(row.Status),
	}
	err = json.Unmarshal(row.Tools, &snapshot.Tools)
	return snapshot, err
}

func readExecutionSnapshotReply(snapshot *execution.Snapshot, sequence pgtype.Int8, text pgtype.Text, pendingJSON []byte, slackSource bool) error {
	if sequence.Valid && text.Valid {
		snapshot.Message = &execution.CommittedMessage{Sequence: sequence.Int64, Text: text.String}
	}
	if len(pendingJSON) == 0 {
		return nil
	}
	var pending *struct {
		execution.PendingInput
		Role string
	}
	if err := json.Unmarshal(pendingJSON, &pending); err != nil {
		return err
	}
	if pending != nil {
		if role, ok := authz.ParseRole(pending.Role); slackSource || (ok && role.Grants(authz.ConversationWrite)) {
			snapshot.PendingInput = &pending.PendingInput
		}
	}
	return nil
}

func (p *Database) CancelChatExecution(ctx context.Context, principal authz.Principal, org, conversationID, executionID uuid.UUID) (execution.Snapshot, error) {
	var snapshot execution.Snapshot
	if principal.Organization() != org || !principal.HavePermission(authz.ConversationWrite) {
		return snapshot, authz.ErrNotAMember
	}
	if err := requireOrganizationID(org); err != nil {
		return snapshot, err
	}
	var changes executionTransitions
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if _, err := queries.LockWebConversation(ctx, dbgen.LockWebConversationParams{
			OrgID: org, ConversationID: conversationID,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return conversation.ErrUnknown
			}
			return err
		}
		found, changed, err := changes.revokeAgentExecution(ctx, queries, org, conversationID, executionID, uuid.Nil)
		if err != nil {
			return err
		}
		if !found {
			return conversation.ErrUnknown
		}
		if changed {
			if err := writeEvent(ctx, queries, audit.Event{
				Organization:  org.String(),
				Actor:         principal.Actor(),
				Action:        audit.ActionChatExecutionCancelled,
				Target:        audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()},
				Outcome:       audit.OutcomeAllowed,
				SourceAddress: principal.SourceAddress(),
				RequestID:     principal.RequestID(),
				Detail:        audit.Detail{"executionId": executionID.String()},
			}); err != nil {
				return err
			}
		}
		snapshot, err = readChatExecutionSnapshot(ctx, queries, principal, org, conversationID, executionID)
		return err
	})
	if err == nil {
		changes.record(ctx)
	}
	return snapshot, err
}
