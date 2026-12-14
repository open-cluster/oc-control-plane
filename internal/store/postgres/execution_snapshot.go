package storage

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

const activeSnapshotLease = `(e.status = 'running' AND e.lease_expires_at > statement_timestamp())`

const snapshotExecutionStatus = `CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
                                     THEN 'queued' ELSE e.status END`

const snapshotTools = `
	CROSS JOIN LATERAL (
		SELECT coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
		    'toolRunId', r.tool_run_id, 'tool', r.tool,
		    'status', CASE WHEN r.outcome = 1 THEN 'succeeded'
		                   WHEN r.active THEN 'running'
		                   WHEN r.outcome IS NULL OR r.error = '` + interruptedToolRunReason + `' THEN 'interrupted'
		                   ELSE 'failed' END,
		    'startedAt', r.started_at, 'finishedAt', r.finished_at, 'truncated', r.truncated
		)) ORDER BY r.active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC), '[]'::jsonb) AS tools
		FROM (
			SELECT r.tool_run_id, r.tool, r.outcome, r.error, r.started_at, r.finished_at, r.truncated,
			       (r.outcome IS NULL AND ` + activeSnapshotLease + `) AS active
			FROM investigation_tool_run r`

const snapshotToolLimit = `
			ORDER BY active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC LIMIT 32
		) r
	) activity`

const chatSnapshotQuery = `
	SELECT e.execution_id, c.conversation_id, NULL::uuid, ` + snapshotExecutionStatus + `,
	       CASE WHEN ` + activeSnapshotLease + ` THEN e.draft_text END,
	       m.sequence, m.text, activity.tools,
	       (SELECT jsonb_build_object('role', member.role, 'occurrenceId', e.pending_input -> 'occurrenceId',
	                                  'questions', e.pending_input -> 'questions')
	            FROM conversation_message input_message
	           JOIN organization_membership member ON member.org_id = input_message.org_id
	           JOIN app_user person ON person.user_id = member.user_id
	           JOIN session s ON s.user_id = person.user_id
	           WHERE input_message.org_id = e.org_id AND input_message.conversation_id = e.conversation_id
	             AND input_message.sequence = e.message_sequence AND input_message.role = 1
	             AND input_message.author_id = $4::uuid::text AND member.user_id = $4
	             AND person.disabled_at IS NULL AND s.session_id = $5
	             AND LEAST(s.expires_at, s.created_at + $6::interval) > statement_timestamp()
	             AND e.status = 'needs_input' AND e.pending_input IS NOT NULL),
	       CASE WHEN ` + activeSnapshotLease + ` THEN e.draft_id ELSE '' END,
	       (SELECT count(*) + count(*) FILTER (WHERE steering_applied)
	          FROM conversation_message steering
	         WHERE steering.org_id = e.org_id AND steering.conversation_id = e.conversation_id
	           AND steering.steering_execution_id = e.execution_id)
	  FROM agent_execution e
	  JOIN conversation c ON c.org_id = e.org_id AND c.conversation_id = e.conversation_id
	  LEFT JOIN conversation_message m ON m.org_id = c.org_id AND m.conversation_id = c.conversation_id
	      AND m.sequence = e.reply_message_sequence AND m.role = 2 AND e.status = 'completed'` + snapshotTools + `
			WHERE r.org_id = e.org_id AND r.execution_id = e.execution_id` + snapshotToolLimit + `
	 WHERE e.org_id = $1 AND e.conversation_id = $2 AND e.execution_id = $3
	   AND c.source = 'web' AND c.deleted_at IS NULL`

const investigationSnapshotQuery = `
	SELECT e.execution_id, CASE WHEN c.source = 'web' AND c.deleted_at IS NULL THEN c.conversation_id END,
	       i.investigation_id,
	       CASE WHEN e.execution_id IS NOT NULL THEN ` + snapshotExecutionStatus + `
	            ELSE CASE i.status WHEN 2 THEN 'completed' WHEN 3 THEN 'failed' WHEN 4 THEN 'cancelled'
	                               ELSE 'queued' END END,
	       NULL::text, NULL::bigint, NULL::text, activity.tools, NULL::jsonb, ''::text, 0::bigint
	  FROM investigation i
	  LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
	  LEFT JOIN conversation c ON c.org_id = i.org_id AND c.conversation_id = i.conversation_id` + snapshotTools + `
			WHERE r.org_id = i.org_id
			  AND (r.execution_id = e.execution_id OR r.investigation_id = i.investigation_id)` + snapshotToolLimit + `
	 WHERE i.org_id = $1 AND i.investigation_id = $2 AND ` + webInvestigationSource

func (p *Database) ChatExecutionSnapshot(ctx context.Context, viewer authz.Principal, org, conversationID, executionID uuid.UUID) (execution.Snapshot, error) {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return execution.Snapshot{}, err
	}
	if viewer.Organization() != org {
		viewer = authz.Principal{}
	}
	_, maximum := session.Lifetimes()
	return readExecutionSnapshot(pool.QueryRow(ctx, chatSnapshotQuery, org, conversationID, executionID,
		viewer.UserID(), viewer.SessionID(), maximum), conversation.ErrUnknown, false)
}

func (p *Database) InvestigationExecutionSnapshot(ctx context.Context, org, id uuid.UUID) (execution.Snapshot, error) {
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return execution.Snapshot{}, err
	}
	return readExecutionSnapshot(pool.QueryRow(ctx, investigationSnapshotQuery, org, id), investigation.ErrUnknown, false)
}

// SaveChatDraft publishes authorized provisional text without extending the worker's lease.
func (p *Database) SaveChatDraft(ctx context.Context, org uuid.UUID, execution AgentExecution, text, draftID string) error {
	if execution.ConversationID == uuid.Nil {
		return ErrAgentExecutionUnavailable
	}
	return p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if _, _, err := agentToolScope(ctx, queries, org, execution); err != nil {
			return err
		}
		return queries.UpdateChatDraft(ctx, dbgen.UpdateChatDraftParams{
			OrgID:       org,
			ExecutionID: execution.ID,
			DraftText:   text,
			DraftID:     draftID,
		})
	})
}

func readExecutionSnapshot(row pgx.Row, unknown error, slackSource bool) (execution.Snapshot, error) {
	var snapshot execution.Snapshot
	var executionID, conversationID, investigationID uuid.NullUUID
	var draft, text *string
	var sequence *int64
	var tools []byte
	var pending *struct {
		execution.PendingInput
		Role string
	}
	err := row.Scan(&executionID, &conversationID, &investigationID, &snapshot.Status, &draft, &sequence, &text, &tools, &pending,
		&snapshot.DraftID, &snapshot.SteeringRevision)
	if errors.Is(err, pgx.ErrNoRows) {
		return snapshot, unknown
	}
	if err != nil {
		return snapshot, err
	}
	snapshot.ExecutionID, snapshot.ConversationID, snapshot.InvestigationID = executionID.UUID, conversationID.UUID, investigationID.UUID
	if draft != nil {
		snapshot.DraftText = *draft
	}
	if sequence != nil && text != nil {
		snapshot.Message = &execution.CommittedMessage{Sequence: *sequence, Text: *text}
	}
	if pending != nil {
		if role, ok := authz.ParseRole(pending.Role); slackSource || (ok && role.Grants(authz.ConversationWrite)) {
			snapshot.PendingInput = &pending.PendingInput
		}
	}
	err = json.Unmarshal(tools, &snapshot.Tools)
	return snapshot, err
}

func (p *Database) CancelChatExecution(ctx context.Context, principal authz.Principal, org, conversationID, executionID uuid.UUID) (execution.Snapshot, error) {
	var snapshot execution.Snapshot
	if principal.Organization() != org || !principal.HavePermission(authz.ConversationWrite) {
		return snapshot, authz.ErrNotAMember
	}
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return snapshot, err
	}
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		if _, err := queries.LockWebConversation(ctx, dbgen.LockWebConversationParams{
			OrgID: org, ConversationID: conversationID,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return conversation.ErrUnknown
			}
			return err
		}
		found, changed, err := revokeAgentExecution(ctx, queries, org, conversationID, executionID, uuid.Nil)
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
		_, maximum := session.Lifetimes()
		snapshot, err = readExecutionSnapshot(tx.QueryRow(ctx, chatSnapshotQuery, org, conversationID, executionID,
			principal.UserID(), principal.SessionID(), maximum), conversation.ErrUnknown, false)
		return err
	})
	return snapshot, err
}
