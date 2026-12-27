package storage

import (
	"context"
	"errors"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/audit"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) SteerChatExecution(
	ctx context.Context, actor authz.Principal, org, chat, id, clientMessageID uuid.UUID, input conversation.NewMessage,
) (conversation.Message, error) {
	if actor.Organization() != org || !actor.HavePermission(authz.ConversationWrite) {
		return conversation.Message{}, authz.ErrNotAMember
	}
	if err := requireOrganizationID(org); err != nil {
		return conversation.Message{}, err
	}
	var message conversation.Message
	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		queries := p.queries.WithTx(tx)
		_, err := queries.LockWebChatAdmission(ctx, dbgen.LockWebChatAdmissionParams{OrgID: org, ConversationID: chat})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrUnknown
		}
		if err != nil {
			return err
		}
		windows, err := queries.LockChatSteering(ctx, dbgen.LockChatSteeringParams{
			OrgID:          org,
			ConversationID: optionalUUID(chat),
			ExecutionID:    id,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return conversation.ErrSteeringConflict
		}
		if err != nil {
			return err
		}
		author := actor.UserID().String()
		if err := authorizeAgentActor(ctx, queries, org, authz.ConversationWrite, author); err != nil {
			return err
		}
		prior, err := queries.FindChatSteering(ctx, dbgen.FindChatSteeringParams{
			OrgID:           org,
			ConversationID:  chat,
			ExecutionID:     id,
			ClientMessageID: clientMessageID,
			AuthorID:        author,
			MessageText:     input.Text,
			AttachmentIds:   input.AttachmentIDs,
		})
		if err == nil {
			if !prior.Matches {
				return conversation.ErrClientMessageConflict
			}
			row, err := queries.AcceptedConversationMessage(ctx, dbgen.AcceptedConversationMessageParams{
				OrgID:           org,
				ConversationID:  chat,
				MessageSequence: prior.Sequence,
			})
			if err != nil {
				return err
			}
			message = conversationMessageFromRow(row)
			if len(input.AttachmentIDs) > 0 {
				message.Attachments, err = messageAttachments(ctx, queries, org, chat, prior.Sequence)
			}
			message.ExecutionID, message.SteeringStatus = id, "accepted"
			if prior.SteeringApplied {
				message.SteeringStatus = "applied"
			} else if windows.Terminal {
				message.SteeringStatus = "unapplied"
			}
			return err
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !windows.Accepting {
			return conversation.ErrSteeringConflict
		}

		message, err = insertConversationMessage(ctx, queries, org, chat, conversation.NewMessage{
			Role:       conversation.RoleUser,
			AuthorID:   author,
			AuthorName: conversation.TruncateText(actor.DisplayName(), conversation.MaxAuthorNameLength),
			Text:       input.Text,
		}, conversation.Window{From: windows.WindowFrom, Until: windows.WindowUntil}, &clientMessageID, "")
		if err != nil {
			return err
		}
		message.Attachments, err = associateAttachments(ctx, queries, actor, chat, message.Sequence, input.AttachmentIDs)
		if err != nil {
			return err
		}
		if err := queries.AttachChatSteering(ctx, dbgen.AttachChatSteeringParams{
			OrgID:           org,
			ConversationID:  chat,
			ExecutionID:     id,
			MessageSequence: message.Sequence,
		}); err != nil {
			return err
		}
		message.ExecutionID, message.SteeringStatus = id, "accepted"
		return writeEvent(ctx, queries, audit.Event{
			Organization:  org.String(),
			Actor:         actor.Actor(),
			Action:        audit.ActionConversationMessage,
			Target:        audit.Target{Kind: audit.TargetConversation, ID: chat.String()},
			Outcome:       audit.OutcomeAllowed,
			SourceAddress: actor.SourceAddress(),
			RequestID:     actor.RequestID(),
			Detail:        audit.Detail{"sequence": message.Sequence, "executionId": id.String()},
		})
	})
	return message, err
}

type ChatSteeringMessage struct {
	Attachments []message.ContentBlock
	Sequence    int64
	Text        string
}

func (p *Database) AgentChatSteering(ctx context.Context, org uuid.UUID, claim AgentExecution, after int64) (int64, []ChatSteeringMessage, error) {
	var messages []ChatSteeringMessage
	err := p.withAgentLease(ctx, org, claim, func(tx pgx.Tx) error {
		rows, err := p.queries.WithTx(tx).ChatSteeringInput(ctx, dbgen.ChatSteeringInputParams{
			OrgID:          org,
			ConversationID: claim.ConversationID,
			ExecutionID:    optionalUUID(claim.ID),
			AfterSequence:  after,
		})
		if err != nil {
			return err
		}
		for _, row := range rows {
			after = row.Sequence
			if authz.Role(row.AuthorRole).Grants(authz.ConversationWrite) {
				messages = append(messages, ChatSteeringMessage{Sequence: row.Sequence, Text: row.Text})
			}
		}
		return nil
	})
	if err != nil || len(messages) == 0 {
		return after, messages, err
	}
	sequences := make([]int64, len(messages))
	for i, row := range messages {
		sequences[i] = row.Sequence
	}
	blocks, err := p.chatAttachmentBlocks(ctx, org, claim.ConversationID, sequences, nil, nil)
	for i := range messages {
		messages[i].Attachments = blocks[messages[i].Sequence]
	}
	return after, messages, err
}

func (s *AgentStateSaver) ThreadCursor() uint64 {
	return s.threadCursor.Load()
}

func (s *AgentStateSaver) markChatSteeringApplied(ctx context.Context, queries *dbgen.Queries, state *agent.AgentState) error {
	through := max(s.threadCursor.Load(), uint64(s.execution.MessageSequence))
	if s.execution.ConversationID == uuid.Nil || state.ThreadCursor <= through {
		return nil
	}
	var sequences []int64
	for _, msg := range state.Context {
		if sequence, ok := agent.ThreadSeqOf(msg); ok && sequence > through {
			sequences = append(sequences, int64(sequence))
		}
	}
	if len(sequences) == 0 {
		return nil
	}
	return queries.MarkChatSteeringApplied(ctx, dbgen.MarkChatSteeringAppliedParams{
		OrgID:          s.organization,
		ConversationID: s.execution.ConversationID,
		ExecutionID:    optionalUUID(s.execution.ID), Sequences: sequences,
	})
}
