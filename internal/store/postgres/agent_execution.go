package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
)

var (
	ErrAgentLeaseLost            = errors.New("agent execution lease is no longer current")
	ErrAgentExecutionUnavailable = errors.New("agent execution is unavailable")
	ErrAgentEvidenceUnavailable  = errors.New("unavailable Tool Run evidence")
	ErrClientMessageConflict     = conversation.ErrClientMessageConflict
)

type AgentExecutionStatus string

const (
	AgentExecutionNeedsInput AgentExecutionStatus = "needs_input"
	AgentExecutionCompleted  AgentExecutionStatus = "completed"
	AgentExecutionFailed     AgentExecutionStatus = "failed"
	AgentExecutionCancelled  AgentExecutionStatus = "cancelled"
)

type AgentExecution struct {
	ID                   uuid.UUID
	ConversationID       uuid.UUID
	InvestigationID      uuid.UUID
	MessageSequence      int64
	ReplyMessageSequence int64
	Status               AgentExecutionStatus
	LeaseToken           uuid.UUID
	LeaseExpiresAt       *time.Time
	StartedAt            *time.Time
	acceptedMessage      conversation.Message
	pendingInput         *agentInput
}

func (execution AgentExecution) ParkedDuration() time.Duration {
	if execution.pendingInput == nil {
		return 0
	}
	return time.Duration(execution.pendingInput.ParkedMicros) * time.Microsecond
}

func (execution AgentExecution) SessionID() string {
	if id := execution.ConversationID; id != uuid.Nil {
		return "conversation/" + id.String()
	}
	return "execution/" + execution.ID.String()
}

const agentExecutionColumns = "e.execution_id, e.conversation_id, e.investigation_id, " +
	"coalesce(e.message_sequence, 0), e.status, e.lease_token, e.lease_expires_at, e.started_at, coalesce(e.reply_message_sequence, 0), " +
	"e.pending_input"

func scanAgentExecution(row pgx.Row, extra ...any) (AgentExecution, error) {
	var execution AgentExecution
	var conversationID, investigationID, leaseToken uuid.NullUUID
	fields := []any{&execution.ID, &conversationID, &investigationID,
		&execution.MessageSequence, &execution.Status, &leaseToken, &execution.LeaseExpiresAt, &execution.StartedAt,
		&execution.ReplyMessageSequence, &execution.pendingInput}
	err := row.Scan(append(fields, extra...)...)
	execution.ConversationID, execution.InvestigationID, execution.LeaseToken = conversationID.UUID, investigationID.UUID, leaseToken.UUID
	return execution, err
}

func (p *Database) AdmitAgentChat(
	ctx context.Context, principal authz.Principal, organization, conversationID, clientMessageID uuid.UUID,
	input conversation.NewMessage,
) (AgentExecution, error) {
	return p.admitChat(ctx, principal, organization, conversationID, clientMessageID, input, false)
}

func (p *Database) admitChat(
	ctx context.Context, principal authz.Principal, organization, conversationID, clientMessageID uuid.UUID,
	input conversation.NewMessage, replayOnly bool,
) (AgentExecution, error) {
	if principal.IsEmpty() || principal.Organization() != organization || !principal.HavePermission(authz.ConversationWrite) {
		return AgentExecution{}, ErrNotAMember
	}
	if clientMessageID == uuid.Nil || strings.TrimSpace(input.Text) == "" {
		return AgentExecution{}, errors.New("client message ID and text are required")
	}

	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return AgentExecution{}, err
	}
	var execution AgentExecution
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		execution, err = p.admitAgentChat(ctx, tx, principal, organization, conversationID, clientMessageID, input, replayOnly)
		return err
	})
	if err != nil {
		return AgentExecution{}, err
	}
	return execution, nil
}

func (p *Database) AdmitConversationMessage(
	ctx context.Context, principal authz.Principal, org, id, clientMessageID uuid.UUID,
	input conversation.NewMessage, replayOnly bool,
) (conversation.AcceptedMessage, error) {
	execution, err := p.admitChat(ctx, principal, org, id, clientMessageID, input, replayOnly)
	if err != nil {
		return conversation.AcceptedMessage{}, err
	}
	return conversation.AcceptedMessage{
		Message:     execution.acceptedMessage,
		ExecutionID: execution.ID,
		Status:      string(execution.Status),
	}, nil
}

func (p *Database) admitAgentChat(
	ctx context.Context, tx pgx.Tx, principal authz.Principal, organization, conversationID, clientMessageID uuid.UUID,
	input conversation.NewMessage, replayOnly bool,
) (AgentExecution, error) {
	if err := lockOrganizationAdmissions(ctx, p.queries.WithTx(tx), organization); err != nil {
		return AgentExecution{}, err
	}
	var now time.Time
	var legacy bool
	err := tx.QueryRow(ctx, `
		SELECT now(), legacy_history FROM conversation
		 WHERE org_id = $1 AND conversation_id = $2 AND source = 'web' AND deleted_at IS NULL
		 FOR UPDATE`, organization, conversationID).Scan(&now, &legacy)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, conversation.ErrUnknown
	}
	if err != nil {
		return AgentExecution{}, fmt.Errorf("locking the Chat Conversation: %w", err)
	}

	lead := conversation.QuestionWindow(conversation.DefaultIncidentWindowLead)
	window := conversation.Window{From: now.Add(-lead), Until: now}
	var from, until *time.Time
	if input.Window != nil {
		window = input.Window.Normalized()
		if !window.Valid(now) {
			return AgentExecution{}, conversation.ErrInvalidWindow
		}
		from, until = &window.From, &window.Until
	}
	authorID := principal.UserID().String()
	var identical bool
	prior, err := scanAgentExecution(tx.QueryRow(ctx, `SELECT `+agentExecutionColumns+`,
	        m.author_id = $4 AND m.text = $5
	        AND m.window_from = coalesce($6::timestamptz, m.created_at - $8::interval)
	        AND m.window_until = coalesce($7::timestamptz, m.created_at)
	   FROM conversation_message m
	   JOIN agent_execution e USING (org_id, conversation_id)
	  WHERE m.org_id = $1 AND m.conversation_id = $2 AND m.client_message_id = $3
	    AND e.message_sequence = m.sequence`,
		organization, conversationID, clientMessageID, authorID, input.Text, from, until, lead.String()), &identical)
	if err == nil {
		if !identical {
			return AgentExecution{}, ErrClientMessageConflict
		}
		prior.acceptedMessage, err = scanMessage(tx.QueryRow(ctx, `
			SELECT sequence, role, author_id, author_name, text, source_reference,
			       investigation_id, created_at, window_from, window_until
			  FROM conversation_message
			 WHERE org_id = $1 AND conversation_id = $2 AND sequence = $3`,
			organization, conversationID, prior.MessageSequence))
		return prior, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, fmt.Errorf("reading accepted Chat input: %w", err)
	}
	if legacy {
		return AgentExecution{}, conversation.ErrLegacyHistory
	}
	if replayOnly {
		return AgentExecution{}, conversation.ErrChatUnavailable
	}

	if err := checkConversationQueueCapacity(ctx, p.queries.WithTx(tx), organization); err != nil {
		return AgentExecution{}, err
	}
	input.Role = conversation.RoleUser
	input.AuthorID = authorID
	input.AuthorName = conversation.Bounded(principal.DisplayName(), conversation.MaxAuthorNameLength)
	message, err := insertConversationMessage(ctx, tx, organization, conversationID, input, window, &clientMessageID, "")
	if err != nil {
		return AgentExecution{}, err
	}
	execution, err := queueAgentChat(ctx, tx, organization, conversationID, message.Sequence)
	if err != nil {
		return AgentExecution{}, err
	}
	if err := writeEvent(ctx, p.queries.WithTx(tx), audit.Event{
		Organization:  organization.String(),
		Actor:         principal.Actor(),
		Action:        audit.ActionConversationMessage,
		Target:        audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()},
		Outcome:       audit.OutcomeAllowed,
		SourceAddress: principal.SourceAddress(),
		RequestID:     principal.RequestID(),
		Detail:        audit.Detail{"sequence": execution.MessageSequence},
	}); err != nil {
		return AgentExecution{}, err
	}
	execution.acceptedMessage = message
	return execution, nil
}

func queueAgentChat(ctx context.Context, tx pgx.Tx, org, conversationID uuid.UUID, sequence int64) (AgentExecution, error) {
	execution, err := scanAgentExecution(tx.QueryRow(ctx, `
		INSERT INTO agent_execution AS e (org_id, execution_id, conversation_id, message_sequence)
		VALUES ($1, $2, $3, $4) RETURNING `+agentExecutionColumns,
		org, uuid.New(), conversationID, sequence))
	if err != nil {
		return AgentExecution{}, fmt.Errorf("creating Chat execution: %w", err)
	}
	return execution, nil
}

const agentExecutionEligible = `
	AND (e.status = 'queued' OR (e.status = 'running' AND e.lease_expires_at <= clock_timestamp()))
	AND (e.investigation_id IS NULL OR EXISTS (SELECT 1 FROM investigation owner
	      WHERE owner.org_id = e.org_id AND owner.investigation_id = e.investigation_id
	        AND owner.status = 1 AND owner.turn IS NULL))
	AND NOT EXISTS (
	    SELECT 1 FROM agent_execution head
	     WHERE head.org_id = e.org_id AND head.conversation_id = e.conversation_id
	       AND head.message_sequence < e.message_sequence
	       AND head.status IN ('queued', 'running', 'needs_input'))`

// ClaimNextAgentExecution discovers one runnable execution across the host's Organizations.
// The owner locks serialize claims with terminal writes and permit checkpoint foreign-key checks.
func (p *Database) ClaimNextAgentExecution(ctx context.Context, leaseFor time.Duration) (uuid.UUID, AgentExecution, error) {
	if leaseFor <= 0 {
		return uuid.Nil, AgentExecution{}, errors.New("agent execution lease must be positive")
	}
	var organization, id uuid.UUID
	var execution AgentExecution
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			WITH chat AS MATERIALIZED (
			    SELECT e.org_id, e.execution_id, e.created_at FROM agent_execution e
			      JOIN conversation c ON c.org_id = e.org_id AND c.conversation_id = e.conversation_id
			     WHERE c.deleted_at IS NULL AND e.status IN ('queued', 'running') `+agentExecutionEligible+`
			     ORDER BY e.created_at, e.execution_id LIMIT 1 FOR NO KEY UPDATE OF c SKIP LOCKED
			), investigation_work AS MATERIALIZED (
			    SELECT e.org_id, e.execution_id, e.created_at FROM agent_execution e
			      JOIN investigation i ON i.org_id = e.org_id AND i.investigation_id = e.investigation_id
			     WHERE e.status IN ('queued', 'running') `+agentExecutionEligible+`
			     ORDER BY e.created_at, e.execution_id LIMIT 1 FOR NO KEY UPDATE OF i SKIP LOCKED
			) SELECT org_id, execution_id FROM (
				SELECT * FROM chat UNION ALL SELECT * FROM investigation_work
			) AS candidates ORDER BY created_at, execution_id LIMIT 1`).Scan(&organization, &id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAgentExecutionUnavailable
		}
		if err != nil {
			return err
		}
		execution, err = p.claimEligibleAgentExecution(ctx, tx, organization, id, leaseFor)
		return err
	})
	if err != nil {
		return uuid.Nil, AgentExecution{}, fmt.Errorf("claiming the next agent execution: %w", err)
	}
	if execution.Status == AgentExecutionFailed {
		return uuid.Nil, AgentExecution{}, ErrAgentExecutionUnavailable
	}
	return organization, execution, nil
}

func (p *Database) ClaimAgentExecution(
	ctx context.Context, organization, id uuid.UUID, leaseFor time.Duration,
) (AgentExecution, error) {
	if leaseFor <= 0 {
		return AgentExecution{}, errors.New("agent execution lease must be positive")
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return AgentExecution{}, err
	}
	var execution AgentExecution
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		owner, err := p.queries.WithTx(tx).AgentExecutionOwner(ctx, dbgen.AgentExecutionOwnerParams{
			OrgID: organization, ExecutionID: id,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAgentExecutionUnavailable
		}
		if err != nil {
			return err
		}
		if owner.ConversationID.Valid {
			if err := p.lockConversation(ctx, tx, organization, uuid.UUID(owner.ConversationID.Bytes)); err != nil {
				return err
			}
		} else if err := lockInvestigation(ctx, p.queries.WithTx(tx), organization, uuid.UUID(owner.InvestigationID.Bytes)); err != nil {
			return err
		}
		execution, err = p.claimEligibleAgentExecution(ctx, tx, organization, id, leaseFor)
		return err
	})
	if err != nil {
		return AgentExecution{}, fmt.Errorf("claiming an agent execution: %w", err)
	}
	if execution.Status == AgentExecutionFailed {
		return AgentExecution{}, ErrAgentExecutionUnavailable
	}
	return execution, nil
}

func (p *Database) claimEligibleAgentExecution(
	ctx context.Context, tx pgx.Tx, organization, id uuid.UUID, leaseFor time.Duration,
) (AgentExecution, error) {
	var slackChat bool
	execution, err := scanAgentExecution(tx.QueryRow(ctx, `
		UPDATE agent_execution AS e
		   SET status = 'running', lease_token = $3, lease_expires_at = clock_timestamp() + $4::interval, draft_text = NULL,
		       started_at = coalesce(e.started_at, clock_timestamp())
		 WHERE e.org_id = $1 AND e.execution_id = $2
		   `+agentExecutionEligible+`
		RETURNING `+agentExecutionColumns+`, EXISTS (SELECT 1 FROM conversation c
		    WHERE c.org_id = e.org_id AND c.conversation_id = e.conversation_id AND c.source = 'slack')`,
		organization, id, uuid.New(), leaseFor.String()), &slackChat)
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, ErrAgentExecutionUnavailable
	}
	if err != nil {
		return AgentExecution{}, err
	}
	queries := p.queries.WithTx(tx)
	if err := interruptAgentToolRuns(ctx, queries, organization, id); err != nil {
		return AgentExecution{}, err
	}
	if slackChat {
		_, origin, err := agentToolScope(ctx, queries, organization, execution)
		if err == nil {
			err = lockSlackInstallation(ctx, tx, organization, origin.IntegrationID, nil)
		}
		if errors.Is(err, ErrAgentToolRunUnavailable) || errors.Is(err, integrations.ErrUnknown) || errors.Is(err, integrations.ErrDisconnected) {
			execution.Status = AgentExecutionFailed
			return execution, endAgentLease(ctx, queries, organization, execution, execution.Status, 0)
		}
		if err != nil {
			return AgentExecution{}, err
		}
	}
	return execution, err
}

func endAgentLease(
	ctx context.Context, queries *dbgen.Queries, organization uuid.UUID,
	execution AgentExecution, status AgentExecutionStatus, replySequence int64,
) error {
	if err := queries.EndAgentLease(ctx, dbgen.EndAgentLeaseParams{
		OrgID: organization, ExecutionID: execution.ID, Status: string(status), ReplySequence: replySequence,
	}); err != nil {
		return err
	}
	if err := interruptAgentToolRuns(ctx, queries, organization, execution.ID); err != nil {
		return err
	}
	return finishAgentCheckpoint(ctx, queries, organization, execution, status)
}

func (p *Database) withAgentLease(ctx context.Context, organization uuid.UUID, execution AgentExecution, action func(pgx.Tx) error) error {
	if execution.LeaseToken == uuid.Nil {
		return ErrAgentLeaseLost
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return p.useAgentLease(ctx, tx, organization, execution, action)
	})
}

func (p *Database) useAgentLease(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution, action func(pgx.Tx) error) error {
	return useExecutionLease(ctx, p.queries.WithTx(tx), org, execution.ID, execution.LeaseToken, func(owned AgentExecution) error {
		if owned.ConversationID != execution.ConversationID || owned.InvestigationID != execution.InvestigationID ||
			owned.MessageSequence != execution.MessageSequence {
			return ErrAgentLeaseLost
		}
		return action(tx)
	})
}

func useExecutionLease(
	ctx context.Context, queries *dbgen.Queries, org, id, token uuid.UUID, action func(AgentExecution) error,
) error {
	if token == uuid.Nil {
		return ErrAgentLeaseLost
	}
	// Lock before checking time so a transaction that waited cannot use an expired lease.
	row, err := queries.LockCurrentExecutionLease(ctx, dbgen.LockCurrentExecutionLeaseParams{
		OrgID: org, ExecutionID: id, LeaseToken: token,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrAgentLeaseLost
	}
	if err != nil {
		return err
	}
	if err := action(AgentExecution{
		ConversationID: uuid.UUID(row.ConversationID.Bytes), InvestigationID: uuid.UUID(row.InvestigationID.Bytes),
		MessageSequence: row.MessageSequence,
	}); err != nil {
		return err
	}
	current, err := queries.AgentLeaseIsCurrent(ctx, row.LeaseExpiresAt)
	if err != nil {
		return err
	}
	if !current {
		return ErrAgentLeaseLost
	}
	return nil
}

func (p *Database) RenewAgentExecution(ctx context.Context, org uuid.UUID, execution AgentExecution, leaseFor time.Duration) error {
	return p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		return p.queries.WithTx(tx).RenewAgentLease(ctx, dbgen.RenewAgentLeaseParams{
			OrgID: org, ExecutionID: execution.ID, LeaseDuration: leaseFor.String(),
		})
	})
}

// AuthorizeInvestigationReport checks current authority before generating a Conclusion.
func (p *Database) AuthorizeInvestigationReport(ctx context.Context, org uuid.UUID, execution AgentExecution) error {
	return p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		_, _, err := agentToolScope(ctx, p.queries.WithTx(tx), org, execution)
		return err
	})
}

// FinishAgentExecution commits the product result and any final native checkpoint in one fenced transaction.
func (p *Database) FinishAgentExecution(ctx context.Context, org uuid.UUID, execution AgentExecution,
	status AgentExecutionStatus, reply string, conclusion *investigation.Conclusion, usage investigation.Usage,
	checkpoint ...*agent.AgentState,
) error {
	return p.finishAgentExecution(ctx, org, execution, status, reply, conclusion, usage, nil, checkpoint...)
}

func (p *Database) FinishAgentChat(ctx context.Context, org uuid.UUID, execution AgentExecution,
	reply string, usage investigation.Usage, checkpoint ...*agent.AgentState,
) (string, error) {
	var fallback string
	err := p.finishAgentExecution(ctx, org, execution, AgentExecutionCompleted, reply, nil, usage, &fallback, checkpoint...)
	if err != nil {
		return "", err
	}
	return fallback, nil
}

func (p *Database) finishAgentExecution(ctx context.Context, org uuid.UUID, execution AgentExecution,
	status AgentExecutionStatus, reply string, conclusion *investigation.Conclusion, usage investigation.Usage,
	titleFallback *string, checkpoint ...*agent.AgentState,
) error {
	if status != AgentExecutionFailed && status != AgentExecutionCompleted {
		return errors.New("invalid agent terminal outcome")
	}
	var state []byte
	if len(checkpoint) > 0 {
		if len(checkpoint) != 1 || status != AgentExecutionCompleted {
			return ErrAgentCheckpoint
		}
		if execution.ConversationID != uuid.Nil {
			var err error
			state, err = encodeAgentCheckpoint(execution.SessionID(), checkpoint[0])
			if err != nil {
				return err
			}
		}
	}
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		conversationID := execution.ConversationID
		var err error
		if conversationID != uuid.Nil {
			err = p.lockConversation(ctx, tx, org, conversationID)
		}
		if err == nil && execution.InvestigationID != uuid.Nil {
			err = lockInvestigation(ctx, p.queries.WithTx(tx), org, execution.InvestigationID)
		}
		if errors.Is(err, conversation.ErrUnknown) || errors.Is(err, investigation.ErrUnknown) {
			return ErrAgentLeaseLost
		}
		if err != nil {
			return err
		}
		return p.useAgentLease(ctx, tx, org, execution, func(tx pgx.Tx) error {
			queries := p.queries.WithTx(tx)
			if execution.ConversationID != uuid.Nil && status == AgentExecutionCompleted {
				_, origin, err := agentToolScope(ctx, queries, org, execution)
				if err != nil {
					return err
				}
				if origin != nil {
					err := lockSlackInstallation(ctx, tx, org, origin.IntegrationID, nil)
					if errors.Is(err, integrations.ErrUnknown) || errors.Is(err, integrations.ErrDisconnected) {
						return ErrAgentToolRunUnavailable
					}
					if err != nil {
						return err
					}
				}
			}
			if state != nil {
				if err := writeAgentCheckpoint(ctx, queries, org, execution, state); err != nil {
					return err
				}
			}
			var sequence int64
			if execution.ConversationID != uuid.Nil {
				if status == AgentExecutionCompleted {
					var err error
					sequence, err = p.insertAgentReply(ctx, tx, org, execution, reply)
					if err != nil {
						return err
					}
					if titleFallback != nil {
						var fallback string
						err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
							var err error
							fallback, err = p.setChatFallbackTitle(ctx, savepoint, org, execution.ConversationID, execution.MessageSequence)
							return err
						})
						if err == nil {
							*titleFallback = fallback
						}
					}
				}
			} else {
				if err := p.finishAgentInvestigation(ctx, tx, org, execution, status, conclusion, usage); err != nil {
					return err
				}
			}
			return endAgentLease(ctx, queries, org, execution, status, sequence)
		})
	})
}

func (p *Database) insertAgentReply(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution, text string) (int64, error) {
	if strings.TrimSpace(text) == "" {
		return 0, errors.New("completed Chat execution has no reply")
	}
	if utf8.RuneCountInString(text) > conversation.MaxMessageTextLength {
		return 0, errors.New("completed Chat reply exceeds the Message limit")
	}
	row, err := p.queries.WithTx(tx).ChatExecutionReplyWindow(ctx, dbgen.ChatExecutionReplyWindowParams{
		OrgID: org, ConversationID: execution.ConversationID, MessageSequence: execution.MessageSequence,
	})
	if err != nil {
		return 0, err
	}
	written, err := insertConversationMessage(ctx, tx, org, execution.ConversationID,
		conversation.NewMessage{Role: conversation.RoleAssistant, Text: text}, conversation.Window{From: row.WindowFrom, Until: row.WindowUntil}, nil, "")
	return written.Sequence, err
}

func (p *Database) finishAgentInvestigation(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution,
	status AgentExecutionStatus, conclusion *investigation.Conclusion, usage investigation.Usage,
) error {
	queries := p.queries.WithTx(tx)
	ended := investigation.StatusFailed
	reason := "agent reply failed"
	result := []byte("{}")
	if status == AgentExecutionCompleted {
		if conclusion == nil {
			return errors.New("completed Investigation requires a validated conclusion")
		}
		if err := validateAgentConclusionEvidence(ctx, tx, org, execution, *conclusion); err != nil {
			return err
		}
		if err := investigation.ValidateConclusionStatus(*conclusion); err != nil {
			return fmt.Errorf("%w: %s", investigation.ErrInvalidConclusion, err)
		}
		if _, _, err := agentToolScope(ctx, queries, org, execution); err != nil {
			return err
		}
		encoded, err := json.Marshal(conclusion)
		if err != nil {
			return err
		}
		ended, reason, result = investigation.StatusConcluded, "", encoded
	}
	updated, err := queries.FinishAgentInvestigation(ctx, dbgen.FinishAgentInvestigationParams{
		OrgID: org, InvestigationID: execution.InvestigationID, Status: int16(ended),
		Conclusion: result, Error: reason, InputTokens: usage.InputTokens, OutputTokens: usage.OutputTokens,
		RunningStatus: int16(investigation.StatusRunning),
	})
	if err != nil {
		return err
	}
	if updated != 1 {
		return ErrAgentLeaseLost
	}
	return nil
}

func revokeAgentExecution(
	ctx context.Context, queries *dbgen.Queries, org, conversationID, id, investigationID uuid.UUID,
) (found, changed bool, err error) {
	row, err := queries.RevokeAgentExecution(ctx, dbgen.RevokeAgentExecutionParams{
		OrgID: org, ConversationID: optionalUUID(conversationID),
		ExecutionID: optionalUUID(id), InvestigationID: optionalUUID(investigationID),
	})
	if err == nil && row.Revoked {
		err = interruptAgentToolRuns(ctx, queries, org, row.RevokedID)
	}
	return row.Found, row.Revoked, err
}
