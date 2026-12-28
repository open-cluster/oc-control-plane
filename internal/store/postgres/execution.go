package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
	observability "github.com/open-cluster/oc-control-plane/internal/telemetry"
)

var (
	ErrAgentLeaseLost            = errors.New("agent execution lease is no longer current")
	ErrAgentExecutionUnavailable = errors.New("agent execution is unavailable")
	ErrAgentEvidenceUnavailable  = errors.New("unavailable Tool Run evidence")
	ErrClientMessageConflict     = conversation.ErrClientMessageConflict
)

type AgentExecution struct {
	ReplyFormat          string
	ID                   uuid.UUID
	ConversationID       uuid.UUID
	InvestigationID      uuid.UUID
	MessageSequence      int64
	ReplyMessageSequence int64
	Status               executionstate.Status
	LeaseToken           uuid.UUID
	LeaseExpiresAt       *time.Time
	StartedAt            *time.Time
	queuedAt             time.Time
	AttachmentFailures   int32
	TerminalReason       string
	usage                investigation.Usage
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

func decodeAgentExecution(execution AgentExecution, leaseExpiresAt, startedAt pgtype.Timestamptz, pendingInput []byte) (AgentExecution, error) {
	if err := checkFiniteTimestamps(leaseExpiresAt, startedAt); err != nil {
		return AgentExecution{}, err
	}
	if leaseExpiresAt.Valid {
		execution.LeaseExpiresAt = new(leaseExpiresAt.Time)
	}
	if startedAt.Valid {
		execution.StartedAt = new(startedAt.Time)
	}
	if pendingInput != nil {
		if err := json.Unmarshal(pendingInput, &execution.pendingInput); err != nil {
			return AgentExecution{}, err
		}
	}
	return execution, nil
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
	if clientMessageID == uuid.Nil || (strings.TrimSpace(input.Text) == "" && len(input.AttachmentIDs) == 0) {
		return AgentExecution{}, errors.New("client message ID and content are required")
	}

	if err := requireOrganizationID(organization); err != nil {
		return AgentExecution{}, err
	}
	var execution AgentExecution
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
		Status:      execution.Status,
	}, nil
}

func (p *Database) admitAgentChat(
	ctx context.Context, tx pgx.Tx, principal authz.Principal, organization, conversationID, clientMessageID uuid.UUID,
	input conversation.NewMessage, replayOnly bool,
) (AgentExecution, error) {
	queries := p.queries.WithTx(tx)
	if err := lockOrganizationAdmissions(ctx, queries, organization); err != nil {
		return AgentExecution{}, err
	}
	admittedAt, err := queries.LockWebChatAdmission(ctx, dbgen.LockWebChatAdmissionParams{
		OrgID: organization, ConversationID: conversationID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, conversation.ErrUnknown
	}
	if err != nil {
		return AgentExecution{}, fmt.Errorf("locking the Chat Conversation: %w", err)
	}

	lead := conversation.QuestionWindow(conversation.DefaultIncidentWindowLead)
	now := admittedAt.Time
	window := conversation.Window{From: now.Add(-lead), Until: now}
	var from, until pgtype.Timestamptz
	if input.Window != nil {
		window = input.Window.Normalized()
		if !window.Valid(now) {
			return AgentExecution{}, conversation.ErrInvalidWindow
		}
		from = pgtype.Timestamptz{Time: window.From, Valid: true}
		until = pgtype.Timestamptz{Time: window.Until, Valid: true}
	}
	authorID := principal.UserID().String()
	row, err := queries.AcceptedChatExecution(ctx, dbgen.AcceptedChatExecutionParams{
		OrgID:           organization,
		ConversationID:  conversationID,
		ClientMessageID: clientMessageID,
		AuthorID:        authorID,
		MessageText:     input.Text,
		ReplyFormat:     input.ReplyFormat,
		AttachmentIds:   input.AttachmentIDs,
		WindowFrom:      from,
		WindowUntil:     until,
		WindowLead:      lead.String(),
	})
	if err == nil {
		prior, err := decodeAgentExecution(AgentExecution{
			ID:                   row.ExecutionID,
			ConversationID:       row.ConversationID.Bytes,
			InvestigationID:      row.InvestigationID.Bytes,
			MessageSequence:      row.MessageSequence,
			ReplyMessageSequence: row.ReplyMessageSequence,
			Status:               executionstate.Status(row.Status),
			LeaseToken:           row.LeaseToken.Bytes,
		}, row.LeaseExpiresAt, row.StartedAt, row.PendingInput)
		if err != nil {
			return AgentExecution{}, fmt.Errorf("reading accepted Chat input: %w", err)
		}
		if !row.Identical.Bool {
			return AgentExecution{}, ErrClientMessageConflict
		}
		row, err := queries.AcceptedConversationMessage(ctx, dbgen.AcceptedConversationMessageParams{
			OrgID:           organization,
			ConversationID:  conversationID,
			MessageSequence: prior.MessageSequence,
		})
		if err == nil {
			prior.acceptedMessage = conversationMessageFromRow(row)
			if len(input.AttachmentIDs) > 0 {
				prior.acceptedMessage.Attachments, err = messageAttachments(ctx, queries, organization, conversationID, prior.MessageSequence)
			}
		}
		return prior, err
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, fmt.Errorf("reading accepted Chat input: %w", err)
	}
	if replayOnly {
		return AgentExecution{}, conversation.ErrChatUnavailable
	}

	if err := checkConversationQueueCapacity(ctx, queries, organization); err != nil {
		return AgentExecution{}, err
	}
	input.Role = conversation.RoleUser
	input.AuthorID = authorID
	input.AuthorName = conversation.TruncateText(principal.DisplayName(), conversation.MaxAuthorNameLength)
	message, err := insertConversationMessage(ctx, queries, organization, conversationID, input, window, &clientMessageID, "")
	if err != nil {
		return AgentExecution{}, err
	}
	if len(input.AttachmentIDs) > 0 {
		if err := authorizeAgentActor(ctx, queries, organization, authz.ConversationWrite, authorID); err != nil {
			return AgentExecution{}, err
		}
		message.Attachments, err = associateAttachments(ctx, queries, principal, conversationID, message.Sequence, input.AttachmentIDs)
		if err != nil {
			return AgentExecution{}, err
		}
	}
	if message.Sequence == 1 {
		if err := queries.SetAutomaticChatTitle(ctx, dbgen.SetAutomaticChatTitleParams{
			OrgID:          organization,
			ConversationID: conversationID,
			Title:          conversation.FallbackTitle(message.Text),
		}); err != nil {
			return AgentExecution{}, err
		}
	}
	execution, err := queueAgentChat(ctx, queries, organization, conversationID, message.Sequence, input.ReplyFormat)
	if err != nil {
		return AgentExecution{}, err
	}
	if err := writeEvent(ctx, queries, audit.Event{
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

func queueAgentChat(ctx context.Context, queries *dbgen.Queries, org, conversationID uuid.UUID, sequence int64, format string) (AgentExecution, error) {
	row, err := queries.QueueChatExecution(ctx, dbgen.QueueChatExecutionParams{
		OrgID:           org,
		ConversationID:  conversationID,
		ExecutionID:     uuid.New(),
		MessageSequence: sequence, ReplyFormat: format,
	})
	if err != nil {
		return AgentExecution{}, fmt.Errorf("creating Chat execution: %w", err)
	}
	return AgentExecution{
		ID:              row.ExecutionID,
		ConversationID:  conversationID,
		MessageSequence: sequence,
		Status:          executionstate.Status(row.Status),
	}, nil
}

// ClaimNextAgentExecution discovers one runnable execution across the host's Organizations.
// The owner locks serialize claims with terminal writes and permit checkpoint foreign-key checks.
func (p *Database) ClaimNextAgentExecution(ctx context.Context, leaseFor time.Duration) (uuid.UUID, AgentExecution, error) {
	if leaseFor <= 0 {
		return uuid.Nil, AgentExecution{}, errors.New("agent execution lease must be positive")
	}
	var organization uuid.UUID
	var changes executionTransitions
	var execution AgentExecution
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		candidate, err := p.queries.WithTx(tx).NextAgentExecutionCandidate(ctx)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAgentExecutionUnavailable
		}
		if err != nil {
			return err
		}
		organization = candidate.OrgID
		execution, err = p.claimEligibleAgentExecution(ctx, tx, organization, candidate.ExecutionID, leaseFor, &changes)
		return err
	})
	if err != nil {
		return uuid.Nil, AgentExecution{}, fmt.Errorf("claiming the next agent execution: %w", err)
	}
	changes.record(ctx)
	if execution.Status == executionstate.Failed {
		execution.recordSettlement(ctx, executionstate.Failed, investigation.Usage{})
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
	if err := requireOrganizationID(organization); err != nil {
		return AgentExecution{}, err
	}
	var changes executionTransitions
	var execution AgentExecution
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
		execution, err = p.claimEligibleAgentExecution(ctx, tx, organization, id, leaseFor, &changes)
		return err
	})
	if err != nil {
		return AgentExecution{}, fmt.Errorf("claiming an agent execution: %w", err)
	}
	changes.record(ctx)
	if execution.Status == executionstate.Failed {
		execution.recordSettlement(ctx, executionstate.Failed, investigation.Usage{})
		return AgentExecution{}, ErrAgentExecutionUnavailable
	}
	return execution, nil
}

func (p *Database) claimEligibleAgentExecution(
	ctx context.Context, tx pgx.Tx, organization, id uuid.UUID, leaseFor time.Duration, changes *executionTransitions,
) (AgentExecution, error) {
	queries := p.queries.WithTx(tx)
	row, err := queries.ClaimEligibleAgentExecution(ctx, dbgen.ClaimEligibleAgentExecutionParams{
		OrgID:         organization,
		ExecutionID:   id,
		LeaseToken:    uuid.New(),
		LeaseDuration: leaseFor.String(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return AgentExecution{}, ErrAgentExecutionUnavailable
	}
	if err != nil {
		return AgentExecution{}, err
	}
	execution, err := decodeAgentExecution(AgentExecution{
		ID:                   row.ExecutionID,
		ConversationID:       row.ConversationID.Bytes,
		InvestigationID:      row.InvestigationID.Bytes,
		MessageSequence:      row.MessageSequence,
		ReplyMessageSequence: row.ReplyMessageSequence,
		Status:               executionstate.Status(row.Status),
		LeaseToken:           row.LeaseToken.Bytes,
		queuedAt:             row.QueuedAt.Time,
		ReplyFormat:          row.ReplyFormat,
		AttachmentFailures:   row.AttachmentFailures,
	}, row.LeaseExpiresAt, row.StartedAt, row.PendingInput)
	if err != nil {
		return AgentExecution{}, err
	}
	if err := changes.interruptAgentToolRuns(ctx, queries, organization, id); err != nil {
		return AgentExecution{}, err
	}
	if row.SlackChat {
		_, origin, err := agentToolScope(ctx, queries, organization, execution)
		if err == nil {
			err = lockSlackInstallation(ctx, tx, organization, origin.IntegrationID, nil)
		}
		if errors.Is(err, ErrAgentToolRunUnavailable) || errors.Is(err, integrations.ErrUnknown) || errors.Is(err, integrations.ErrDisconnected) {
			execution.Status = executionstate.Failed
			execution.TerminalReason = "authorization_revoked"
			return execution, changes.endAgentLease(ctx, queries, organization, execution, execution.Status, 0)
		}
		if err != nil {
			return AgentExecution{}, err
		}
	}
	return execution, err
}

func (changes *executionTransitions) endAgentLease(
	ctx context.Context, queries *dbgen.Queries, organization uuid.UUID,
	execution AgentExecution, status executionstate.Status, replySequence int64,
) error {
	if err := queries.EndAgentLease(ctx, dbgen.EndAgentLeaseParams{
		OrgID:          organization,
		ExecutionID:    execution.ID,
		Status:         string(status),
		ReplySequence:  replySequence,
		TerminalReason: execution.TerminalReason,
		InputTokens:    execution.usage.InputTokens,
		OutputTokens:   execution.usage.OutputTokens,
	}); err != nil {
		return err
	}
	if err := changes.interruptAgentToolRuns(ctx, queries, organization, execution.ID); err != nil {
		return err
	}
	return finishAgentCheckpoint(ctx, queries, organization, execution, status)
}

func (p *Database) RetryAttachmentRead(ctx context.Context, org uuid.UUID, execution AgentExecution, delay time.Duration) error {
	return p.withAgentLease(ctx, org, execution, func(tx pgx.Tx) error {
		return p.queries.WithTx(tx).RetryAttachmentRead(ctx, dbgen.RetryAttachmentReadParams{
			OrgID:       org,
			ExecutionID: execution.ID,
			Delay:       delay.String(),
		})
	})
}

func (p *Database) withAgentLease(ctx context.Context, organization uuid.UUID, execution AgentExecution, action func(pgx.Tx) error) error {
	if execution.LeaseToken == uuid.Nil {
		return ErrAgentLeaseLost
	}
	if err := requireOrganizationID(organization); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
		OrgID:       org,
		ExecutionID: id,
		LeaseToken:  token,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrAgentLeaseLost
	}
	if err != nil {
		return err
	}
	if err := action(AgentExecution{
		ConversationID:  uuid.UUID(row.ConversationID.Bytes),
		InvestigationID: uuid.UUID(row.InvestigationID.Bytes),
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
			OrgID:         org,
			ExecutionID:   execution.ID,
			LeaseDuration: leaseFor.String(),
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
	status executionstate.Status, reply string, conclusion *investigation.Conclusion, usage investigation.Usage,
	checkpoint ...*agent.AgentState,
) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if status != executionstate.Failed && status != executionstate.Completed {
		return errors.New("invalid agent terminal outcome")
	}
	var state []byte
	if len(checkpoint) > 0 {
		if len(checkpoint) != 1 || status != executionstate.Completed {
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
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	var changes executionTransitions
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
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
			if execution.ConversationID != uuid.Nil && status == executionstate.Completed {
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
				if status == executionstate.Completed {
					var err error
					sequence, err = p.insertAgentReply(ctx, tx, org, execution, reply)
					if err != nil {
						return err
					}
				}
			} else {
				if err := p.finishAgentInvestigation(ctx, tx, org, execution, status, conclusion, usage); err != nil {
					return err
				}
			}
			execution.usage = usage
			return changes.endAgentLease(ctx, queries, org, execution, status, sequence)
		})
	})
	if err == nil {
		changes.record(ctx)
		execution.recordSettlement(ctx, status, usage)
	}
	return err
}

func (execution AgentExecution) recordSettlement(ctx context.Context, status executionstate.Status, usage investigation.Usage) {
	if execution.StartedAt != nil {
		kind := "chat"
		if execution.InvestigationID != uuid.Nil {
			kind = "investigation"
		}
		observability.ExecutionFinished(ctx, kind, string(status), execution.TerminalReason, execution.queuedAt, *execution.StartedAt, execution.ParkedDuration(), usage.InputTokens, usage.OutputTokens)
	}
}

func (p *Database) insertAgentReply(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution, text string) (int64, error) {
	if strings.TrimSpace(text) == "" {
		return 0, errors.New("completed Chat execution has no reply")
	}
	format, text := executionstate.ModelReplyContent(execution.ReplyFormat, text)
	input := conversation.NewMessage{Role: conversation.RoleAssistant, Text: text}
	if format == executionstate.OpenUIFormat {
		input.OpenUILang, input.Text = text, executionstate.PresentationNotice
	}

	queries := p.queries.WithTx(tx)
	row, err := queries.ChatExecutionReplyWindow(ctx, dbgen.ChatExecutionReplyWindowParams{
		OrgID:           org,
		ConversationID:  execution.ConversationID,
		MessageSequence: execution.MessageSequence,
	})
	if err != nil {
		return 0, err
	}
	written, err := insertConversationMessage(ctx, queries, org, execution.ConversationID,
		input, conversation.Window{From: row.WindowFrom, Until: row.WindowUntil}, nil, "")
	return written.Sequence, err
}

func (p *Database) finishAgentInvestigation(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution,
	status executionstate.Status, conclusion *investigation.Conclusion, usage investigation.Usage,
) error {
	queries := p.queries.WithTx(tx)
	reason := executionstate.FailureMessage(execution.TerminalReason)
	result := []byte("{}")
	if status == executionstate.Completed {
		if conclusion == nil {
			return errors.New("completed Investigation requires a validated conclusion")
		}
		if err := validateAgentConclusionEvidence(ctx, queries, org, execution, *conclusion); err != nil {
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
		reason, result = "", encoded
	}
	updated, err := queries.FinishAgentInvestigation(ctx, dbgen.FinishAgentInvestigationParams{
		OrgID:           org,
		InvestigationID: execution.InvestigationID,

		Conclusion:   result,
		Error:        reason,
		InputTokens:  usage.InputTokens,
		OutputTokens: usage.OutputTokens,
	})
	if err != nil {
		return err
	}
	if updated != 1 {
		return ErrAgentLeaseLost
	}
	return nil
}

func (changes *executionTransitions) revokeAgentExecution(
	ctx context.Context, queries *dbgen.Queries, org, conversationID, id, investigationID uuid.UUID,
) (found, changed bool, err error) {
	row, err := queries.RevokeAgentExecution(ctx, dbgen.RevokeAgentExecutionParams{
		OrgID:           org,
		ConversationID:  optionalUUID(conversationID),
		ExecutionID:     optionalUUID(id),
		InvestigationID: optionalUUID(investigationID),
	})
	if err == nil && row.Revoked {
		changes.cancelled++
		err = changes.interruptAgentToolRuns(ctx, queries, org, row.RevokedID)
	}
	return row.Found, row.Revoked, err
}
