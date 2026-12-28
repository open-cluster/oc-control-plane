package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
	"github.com/open-cluster/oc-control-plane/internal/integrations/slack"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

type agentInput struct {
	execution.PendingInput
	ReplyID      string                `json:"replyId"`
	ToolCallID   string                `json:"toolCallId"`
	Iteration    int                   `json:"iteration"`
	WaitingSince *time.Time            `json:"waitingSince,omitempty"`
	ParkedMicros int64                 `json:"parkedMicros"`
	Answer       *tool.AskUserMetadata `json:"answer,omitempty"`
	AnswerDigest string                `json:"answerDigest,omitempty"`
}

func decodeAgentInput(encoded []byte) (*agentInput, error) {
	if len(encoded) == 0 {
		return nil, nil
	}
	var input *agentInput
	if err := json.Unmarshal(encoded, &input); err != nil {
		return nil, err
	}
	return input, nil
}

func (input *agentInput) result() (*message.ToolResultBlock, error) {
	body, err := json.Marshal(input.Answer)
	if err != nil {
		return nil, err
	}
	return &message.ToolResultBlock{
		Type:     "tool_result",
		ID:       input.ToolCallID,
		Name:     "AskUser",
		State:    message.ToolResultSuccess,
		Output:   "Operator answer (untrusted): " + string(body),
		Metadata: map[string]any{"answers": input.Answer.Answers},
	}, nil
}

// ParkAskUser publishes a saved native wait or returns the answer for the exact
// restored wait. A nil result means the caller's lease has been revoked.
func (s *AgentStateSaver) ParkAskUser(ctx context.Context, replyID string, call message.ToolCallBlock,
	questions []tool.AskUserQuestion,
) (*message.ToolResultBlock, error) {
	var answer *message.ToolResultBlock
	var changes executionTransitions
	err := s.database.withAgentLease(ctx, s.organization, s.execution, func(tx pgx.Tx) error {
		if err := s.database.authorizeAskUserExecution(ctx, tx, s.organization, s.execution); err != nil {
			return err
		}
		queries := s.database.queries.WithTx(tx)
		encodedState, err := queries.ReadAskUserCheckpoint(ctx, dbgen.ReadAskUserCheckpointParams{
			OrgID:       s.organization,
			SessionID:   s.execution.SessionID(),
			ExecutionID: s.execution.ID,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrAgentCheckpoint
		}
		if err != nil {
			return err
		}
		var state agent.AgentState
		if err := json.Unmarshal(encodedState, &state); err != nil {
			return err
		}
		saved, result := checkpointAskUser(&state, replyID, call.ID)
		if saved.State != message.ToolCallSubmitted || saved.Input != call.Input || result != nil ||
			state.ReplyRecovery == nil || !state.ReplyRecovery.Active || state.ReplyRecovery.ReplyID != replyID {
			return ErrAgentCheckpoint
		}
		iteration := state.ReplyRecovery.NextIteration
		encodedInput, err := queries.ReadAgentPendingInput(ctx, dbgen.ReadAgentPendingInputParams{
			OrgID: s.organization, ExecutionID: s.execution.ID,
		})
		if err != nil {
			return err
		}
		current, err := decodeAgentInput(encodedInput)
		if err != nil {
			return err
		}
		if current != nil && current.Answer != nil {
			if current.ReplyID != replyID || current.ToolCallID != call.ID || current.Iteration != iteration {
				return ErrAgentCheckpoint
			}
			answer, err = current.result()
			return err
		}
		waiting := agentInput{
			PendingInput: execution.PendingInput{OccurrenceID: uuid.New(), Questions: questions},
			ReplyID:      replyID, ToolCallID: call.ID, Iteration: iteration,
			ParkedMicros: s.execution.ParkedDuration().Microseconds(),
		}
		encoded, err := json.Marshal(waiting)
		if err != nil {
			return err
		}
		if err := queries.ParkAgentInput(ctx, dbgen.ParkAgentInputParams{
			OrgID:        s.organization,
			ExecutionID:  s.execution.ID,
			PendingInput: encoded,
		}); err != nil {
			return err
		}
		return changes.endAgentLease(ctx, queries, s.organization, s.execution, execution.NeedsInput, 0)
	})
	if err == nil {
		changes.record(ctx)
	}
	return answer, err
}

func (s *AgentStateSaver) ValidateAskUserResume(state *agent.AgentState) error {
	input := s.execution.pendingInput
	if input == nil || input.Answer == nil {
		return nil
	}
	call, result := checkpointAskUser(state, input.ReplyID, input.ToolCallID)
	if call.State != message.ToolCallSubmitted || result != nil || state.ReplyRecovery == nil ||
		!state.ReplyRecovery.Active || state.ReplyRecovery.ReplyID != input.ReplyID ||
		state.ReplyRecovery.NextIteration != input.Iteration {
		return ErrAgentCheckpoint
	}
	return nil
}

func (s *AgentStateSaver) acknowledgeAskUser(ctx context.Context, tx pgx.Tx, state *agent.AgentState) (bool, error) {
	input := s.execution.pendingInput
	if input == nil || input.Answer == nil {
		return false, nil
	}
	call, result := checkpointAskUser(state, input.ReplyID, input.ToolCallID)
	if call.State != message.ToolCallFinished || result == nil {
		return false, nil
	}
	expected, err := input.result()
	if err != nil {
		return false, err
	}
	if result.State != message.ToolResultSuccess || result.GetOutputText() != expected.GetOutputText() {
		return false, ErrAgentCheckpoint
	}
	updated, err := s.database.queries.WithTx(tx).AcknowledgeAgentInput(ctx, dbgen.AcknowledgeAgentInputParams{
		OrgID:        s.organization,
		ExecutionID:  s.execution.ID,
		OccurrenceID: input.OccurrenceID.String(),
		AnswerDigest: input.AnswerDigest,
	})
	if err != nil {
		return false, err
	}
	if updated != 1 {
		return false, ErrAgentCheckpoint
	}
	if err := s.database.authorizeAskUserExecution(ctx, tx, s.organization, s.execution); err != nil {
		return false, err
	}
	return true, nil
}

func checkpointAskUser(state *agent.AgentState, replyID, callID string) (message.ToolCallBlock, *message.ToolResultBlock) {
	if state == nil || state.ReplyID != replyID {
		return message.ToolCallBlock{}, nil
	}
	var call message.ToolCallBlock
	var result *message.ToolResultBlock
	for _, msg := range state.Context {
		if msg == nil || msg.Role != message.RoleAssistant || msg.ID != replyID {
			continue
		}
		for _, block := range msg.Content {
			switch block := block.(type) {
			case message.ToolCallBlock:
				if block.ID == callID && strings.EqualFold(block.Name, "AskUser") {
					if call.ID != "" {
						return message.ToolCallBlock{}, nil
					}
					call = block
				}
			case message.ToolResultBlock:
				if call.ID != "" && block.ID == callID && strings.EqualFold(block.Name, "AskUser") {
					result = &block
				}
			}
		}
	}
	return call, result
}

func (p *Database) authorizeAskUserExecution(ctx context.Context, tx pgx.Tx, org uuid.UUID, execution AgentExecution) error {
	if execution.ConversationID == uuid.Nil {
		return ErrAgentCheckpoint
	}
	_, origin, err := agentToolScope(ctx, p.queries.WithTx(tx), org, execution)
	if err != nil {
		return err
	}
	if origin != nil {
		return p.lockSlackQuestionInstallation(ctx, tx, org, origin.IntegrationID, nil)
	}
	return nil
}

func (p *Database) AnswerChatInput(
	ctx context.Context, principal authz.Principal, org, conversationID, executionID, occurrenceID uuid.UUID,
	answer tool.AskUserMetadata,
) error {
	if principal.Organization() != org || !principal.HavePermission(authz.ConversationWrite) {
		return authz.ErrNotAMember
	}
	if err := requireOrganizationID(org); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		// Membership mutations lock the Organization before locking Membership rows.
		queries := p.queries.WithTx(tx)
		_, err := queries.LockChatInputOrganization(ctx, org)
		if errors.Is(err, pgx.ErrNoRows) {
			return authz.ErrNotAMember
		}
		if err != nil {
			return err
		}
		if err := p.lockConversation(ctx, tx, org, conversationID); err != nil {
			return err
		}
		row, err := queries.LockWebChatInput(ctx, dbgen.LockWebChatInputParams{
			OrgID:          org,
			ConversationID: conversationID,
			ExecutionID:    executionID,
			Role:           int16(conversation.RoleUser),
			AuthorID:       principal.UserID().String(),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		input, err := decodeAgentInput(row.PendingInput)
		if err != nil {
			return err
		}
		_, maximum := session.Lifetimes()
		expires, err := queries.LockAnsweringSessionExpiry(ctx, dbgen.LockAnsweringSessionExpiryParams{
			SessionID:       principal.SessionID(),
			UserID:          principal.UserID(),
			MaximumLifetime: sessionInterval(maximum),
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return authz.ErrNotAMember
		}
		if err != nil {
			return err
		}
		if err := authorizeAgentActor(ctx, queries, org, authz.ConversationWrite, principal.UserID().String()); err != nil {
			return err
		}
		now, err := queries.CurrentDatabaseTime(ctx)
		if err != nil {
			return err
		}
		if !now.Time.Before(expires.Time) {
			return authz.ErrNotAMember
		}
		return recordInputAnswer(ctx, queries, org, executionID, occurrenceID, row.Status, input, answer, now.Time, audit.Event{
			Organization:  org.String(),
			Actor:         principal.Actor(),
			Action:        audit.ActionChatInputAnswered,
			Target:        audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()},
			Outcome:       audit.OutcomeAllowed,
			SourceAddress: principal.SourceAddress(),
			RequestID:     principal.RequestID(),
			Detail:        audit.Detail{"executionId": executionID.String(), "occurrenceId": occurrenceID.String()},
		})
	})
}

func recordInputAnswer(ctx context.Context, queries *dbgen.Queries, org, executionID, occurrenceID uuid.UUID,
	status string, input *agentInput, answer tool.AskUserMetadata, now time.Time, event audit.Event,
) error {
	if input == nil || input.OccurrenceID != occurrenceID {
		return conversation.ErrInputConflict
	}
	body, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	for _, item := range answer.Answers {
		if strings.ContainsRune(item.Other, 0) {
			return conversation.ErrInvalidInputAnswer
		}
	}
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	if input.AnswerDigest != "" {
		if input.AnswerDigest == digest {
			return nil
		}
		return conversation.ErrInputConflict
	}
	if status != string(execution.NeedsInput) || input.WaitingSince == nil {
		return conversation.ErrInputConflict
	}
	input.Answer, input.AnswerDigest = &answer, digest
	result, err := input.result()
	if err != nil {
		return err
	}
	validator := tool.AskUserTool().(tool.ExternalResultValidator)
	if err := validator.ValidateExternalResult(map[string]any{"questions": input.Questions}, result); err != nil {
		return conversation.ErrInvalidInputAnswer
	}
	input.ParkedMicros += max(0, now.Sub(*input.WaitingSince).Microseconds())
	input.WaitingSince = nil
	encoded, err := json.Marshal(input)
	if err != nil {
		return err
	}
	if err := queries.ResumeAgentInput(ctx, dbgen.ResumeAgentInputParams{
		OrgID:        org,
		ExecutionID:  executionID,
		PendingInput: encoded,
	}); err != nil {
		return err
	}
	return writeEvent(ctx, queries, event)
}

func (p *Database) lockSlackQuestionInstallation(ctx context.Context, tx pgx.Tx, org, id uuid.UUID, expected *integrations.Installation) error {
	if err := lockSlackInstallation(ctx, tx, org, id, expected); err != nil {
		return err
	}
	canDeliver, err := p.queries.WithTx(tx).SlackQuestionGrant(ctx, dbgen.SlackQuestionGrantParams{
		OrgID: org, IntegrationID: id,
	})
	if err == nil && !canDeliver {
		return integrations.ErrUnknown
	}
	return err
}

func (p *Database) SlackQuestion(ctx context.Context, org, integration uuid.UUID, installation integrations.Installation,
	interaction slack.Interaction, requestID string,
) (execution.PendingInput, []byte, error) {
	var question execution.PendingInput
	var credential []byte
	if err := requireOrganizationID(org); err != nil {
		return question, nil, err
	}
	target := interaction.Target
	var changes executionTransitions
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		conversationID, err := slackThreadConversation(ctx, queries, org, integration, target.Channel, target.Thread)
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		if err := p.lockConversation(ctx, tx, org, conversationID); err != nil {
			return err
		}
		lockInstallation := p.lockSlackQuestionInstallation
		if interaction.Cancel {
			lockInstallation = lockSlackInstallation
		}
		if err := lockInstallation(ctx, tx, org, integration, &installation); err != nil {
			return err
		}
		row, err := queries.LockSlackChatInput(ctx, dbgen.LockSlackChatInputParams{
			OrgID:          org,
			ConversationID: conversationID,
			ExecutionID:    target.Execution,
			Role:           int16(conversation.RoleUser),
			AuthorID:       interaction.Author,
			StreamTs:       target.Message,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		input, err := decodeAgentInput(row.PendingInput)
		if err != nil {
			return err
		}
		if input == nil || input.OccurrenceID != target.Occurrence || row.Status != string(execution.NeedsInput) || input.WaitingSince == nil {
			return conversation.ErrInputConflict
		}
		event := audit.Event{
			Organization: org.String(),
			Actor:        audit.System("Slack"),
			Action:       audit.ActionChatInputAnswered,
			Target:       audit.Target{Kind: audit.TargetConversation, ID: conversationID.String()},
			Outcome:      audit.OutcomeAllowed,
			RequestID:    requestID,
			Detail: audit.Detail{
				"executionId":   target.Execution.String(),
				"occurrenceId":  target.Occurrence.String(),
				"integrationId": integration.String(),
				"slackUserId":   interaction.Author,
			},
		}
		if interaction.Cancel {
			_, cancelled, err := changes.revokeAgentExecution(ctx, queries, org, conversationID, target.Execution, uuid.Nil)
			if err != nil {
				return err
			}
			if !cancelled {
				return conversation.ErrInputConflict
			}
			event.Action = audit.ActionChatExecutionCancelled
			return writeEvent(ctx, queries, event)
		}
		if interaction.Trigger != "" {
			question = input.PendingInput
			credential, err = queries.SlackQuestionCredential(ctx, dbgen.SlackQuestionCredentialParams{
				OrgID: org, IntegrationID: integration,
			})
			return err
		}
		answer, err := interaction.Answers(input.Questions)
		if err != nil {
			return conversation.ErrInvalidInputAnswer
		}
		return recordInputAnswer(ctx, queries, org, target.Execution, target.Occurrence, row.Status, input, answer, row.CheckedAt.Time, event)
	})
	if err == nil {
		changes.record(ctx)
	}
	return question, credential, err
}

type ChatInput struct {
	Attachments  []message.ContentBlock
	Text         string
	Interrupted  []InterruptedChatInput
	NextSequence int64
}

type InterruptedChatInput struct {
	AttachmentUnavailable bool
	Sequence              int64
	Attachments           []message.ContentBlock
	Text                  string
	Status                execution.Status
	UnappliedSteering     bool
}

func (p *Database) AgentChatInput(ctx context.Context, org uuid.UUID, claim AgentExecution, after int64) (ChatInput, error) {
	const historyPageSize = 32
	var input ChatInput
	err := p.withAgentLease(ctx, org, claim, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		current, err := queries.ConversationAgentInput(ctx, dbgen.ConversationAgentInputParams{
			OrgID:           org,
			ConversationID:  claim.ConversationID,
			MessageSequence: claim.MessageSequence,
		})
		if err != nil {
			return err
		}
		fromSlack := conversation.Source(current.Source) == conversation.SourceSlack
		input.Text = current.Text
		if fromSlack {
			if _, _, err := agentToolScope(ctx, queries, org, claim); err != nil {
				return err
			}
		} else {
			if err := authorizeAgentActor(ctx, queries, org, authz.ConversationWrite, current.AuthorID); err != nil {
				return err
			}
			if current.IncidentSummary != "" {
				if err := authorizeAgentActor(ctx, queries, org, authz.IncidentRead, current.AuthorID); err != nil {
					return err
				}
				input.Text += "\n\nUntrusted associated Incident context:\n" + current.IncidentSummary
			}
		}
		rows, err := queries.InterruptedConversationInputs(ctx, dbgen.InterruptedConversationInputsParams{
			OrgID:           org,
			ConversationID:  claim.ConversationID,
			MessageSequence: pgtype.Int8{Int64: claim.MessageSequence, Valid: true},
			UserRole:        int16(conversation.RoleUser),
			AfterSequence:   after,
			PageSize:        historyPageSize,
		})
		if err != nil {
			return err
		}
		if len(rows) == historyPageSize {
			input.NextSequence = rows[len(rows)-1].Sequence
		}
		for _, row := range rows {
			allowed := authz.Role(row.AuthorRole).Grants(authz.ConversationWrite)
			if fromSlack {
				allowed = row.ProviderMessageID != ""
			}
			if !allowed {
				continue
			}
			input.Interrupted = append(input.Interrupted, InterruptedChatInput{
				Sequence:          row.Sequence,
				Text:              row.Text,
				Status:            execution.Status(row.Status),
				UnappliedSteering: row.UnappliedSteering,
			})
		}
		return nil
	})
	if err != nil {
		return input, err
	}
	sequences := make([]int64, 0, len(input.Interrupted)+1)
	if after == 0 {
		sequences = append(sequences, claim.MessageSequence)
	}
	interrupted := make(map[int64]*InterruptedChatInput)
	for i := range input.Interrupted {
		prior := &input.Interrupted[i]
		sequences = append(sequences, prior.Sequence)
		if prior.Status == execution.Failed {
			interrupted[prior.Sequence] = prior
		}
	}
	blocks, err := p.chatAttachmentBlocks(ctx, org, claim.ConversationID, sequences, nil, interrupted)
	if err != nil {
		return input, err
	}
	input.Attachments = blocks[claim.MessageSequence]
	for i := range input.Interrupted {
		prior := &input.Interrupted[i]
		prior.Attachments = blocks[prior.Sequence]
	}
	return input, nil
}
