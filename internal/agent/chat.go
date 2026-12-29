package agent

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/event"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

var errChatHistoryCompaction = errors.New("could not compact interrupted Chat input")

type chatHistoryCompaction struct{}

func (r claimedReply) runChat(processCtx, leaseCtx, runCtx context.Context, stop context.CancelFunc, profile ExecutionProfile) error {
	input := func(ctx context.Context) (*message.Msg, error) {
		if profile.Input != nil {
			text, err := profile.Input(ctx)
			return message.UserMsg("user", text), err
		}
		return prepareChatInput(ctx, r.db, r.org, r.execution, r.runtime, profile.Model)
	}
	publish, end := r.live.Begin(r.org, r.execution.ID, r.execution.LeaseToken)
	defer end()
	var askUser func(event.RequireExternalExecutionEvent) (bool, error)
	if profile.Toolkit != nil && profile.Toolkit.Get("AskUser") != nil {
		secretForms := modelSecretForms(r.modelSecret)
		askUser = func(request event.RequireExternalExecutionEvent) (bool, error) {
			return handleAskUser(runCtx, r.runtime, r.lifecycle.AgentStateSaver, request, secretForms)
		}
	}
	runCtx = agent.WithThreadInput(runCtx, uint64(r.execution.MessageSequence))
	checkpoint, usage, err := r.runNativeReply(processCtx, leaseCtx, runCtx, stop, input, publish, askUser)
	if checkpoint == nil {
		return err
	}
	return finishChatReply(leaseCtx, r.db, r.org, r.execution, checkpoint, usage, r.modelSecret)
}

func chatMessage(text string, files []message.ContentBlock) *message.Msg {
	if len(files) == 0 {
		return message.UserMsg("user", text)
	}
	blocks := make([]message.ContentBlock, 0, len(files)+1)
	if text != "" {
		blocks = append(blocks, message.TextBlock{Type: "text", Text: text})
	}
	return message.UserMsg("user", append(blocks, files...))
}

func prepareChatInput(ctx context.Context, db *storage.Database, org uuid.UUID,
	claim storage.AgentExecution, runtime *agent.UnifiedAgent, chatModel model.ChatModel,
) (*message.Msg, error) {
	var current *message.Msg
	compactCtx := context.WithValue(ctx, chatHistoryCompaction{}, true)
	var after int64
	for {
		input, err := db.AgentChatInput(ctx, org, claim, after)
		if err != nil {
			return nil, err
		}

		if current == nil {
			current = chatMessage(input.Text, input.Attachments)
		}
		if len(input.Interrupted) > 0 {
			currentTokens := chatModel.CountTokens([]*message.Msg{current}, nil)
			for _, previous := range input.Interrupted {
				marker := "The reply to previous msg ended with status " + string(previous.Status) + "."
				if previous.AttachmentUnavailable {
					marker += " Some attachments were unavailable. Do not infer missing content."
				}
				if previous.UnappliedSteering {
					marker = "The previous steering Message belonged to an earlier completed turn and was not applied to that reply."
				}
				var history []*message.Msg
				if previous.Text != "" || len(previous.Attachments) > 0 {
					history = append(history, chatMessage(previous.Text, previous.Attachments))
				}
				history = append(history, message.UserMsg("user", marker))
				if err := runtime.Observe(ctx, history); err != nil {
					return nil, err
				}
				view := runtime.ThreadView()
				if view.InputTokens+currentTokens >= view.CompactAt {
					if _, err := runtime.CompactStrict(compactCtx, agent.CompactStrictOptions{}); err != nil {
						return nil, errChatHistoryCompaction
					}
				}
			}
		}
		if input.NextSequence == 0 {
			return current, nil
		}
		after = input.NextSequence
	}
}

func sanitizeAnswer(checkpoint *agent.AgentState, modelSecret string) (string, bool) {
	index, start := terminalReply(checkpoint)
	if index < 0 {
		return "", false
	}
	nativeMessage := checkpoint.Context[index]
	var text strings.Builder
	for _, block := range nativeMessage.Content[start:] {
		if part, ok := block.(message.TextBlock); ok {
			text.WriteString(part.Text)
		}
	}
	native := text.String()
	reply := redactModelSecret(strings.ReplaceAll(native, "\x00", ""), modelSecretForms(modelSecret))
	if reply != native {
		checkpoint.Context[index] = replaceFinalReply(nativeMessage, start, reply)
	}
	return reply, reply != native
}

func finishChatReply(ctx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution,
	checkpoint *agent.AgentState, usage investigation.Usage, modelSecret string,
) error {
	native, changed := sanitizeAnswer(checkpoint, modelSecret)
	format, reply := executionstate.ModelReplyContent(execution.RequestedReplyFormat, native)
	execution.ReplyContentFormat = format
	changed = changed || reply != native
	if limitedReply(checkpoint) {
		execution.TerminalReason = "iteration_limit"
		if format == "" && strings.TrimSpace(reply) != "" {
			reply = "Iteration limit reached. Partial results follow.\n\n" + reply
			changed = true
		}
	}
	if strings.TrimSpace(reply) == "" {
		return failAgentExecution(ctx, db, org, execution, usage)
	}
	var promoted []*agent.AgentState
	if changed {
		index, start := terminalReply(checkpoint)
		checkpoint.Context[index] = replaceFinalReply(checkpoint.Context[index], start, reply)
		promoted = append(promoted, checkpoint)
	}
	err := db.FinishAgentExecution(ctx, org, execution, executionstate.Completed, reply, nil, usage, promoted...)
	if errors.Is(err, authz.ErrNotAMember) || errors.Is(err, storage.ErrAgentToolRunUnavailable) {
		execution.TerminalReason = failureReason(ctx, err)
		return failAgentExecution(ctx, db, org, execution, usage)
	}
	return err
}

func terminalReply(state *agent.AgentState) (int, int) {
	for index, msg := range slices.Backward(state.Context) {
		if msg == nil || msg.Role != message.RoleAssistant || msg.ID != state.ReplyID {
			continue
		}
		// Earlier Tool rounds share this Message.
		start := 0
		for i, block := range msg.Content {
			switch block.(type) {
			case message.ToolCallBlock, message.ToolResultBlock:
				start = i + 1
			}
		}
		return index, start
	}
	return -1, 0
}

func replaceFinalReply(native *message.Msg, start int, answer string) *message.Msg {
	// Keep native block identities and opaque provider continuation blocks intact.
	reply := *native
	reply.Content = slices.Clone(native.Content)
	lastText := -1
	for i := start; i < len(reply.Content); i++ {
		if _, ok := reply.Content[i].(message.TextBlock); ok {
			lastText = i
		}
	}
	if lastText < 0 {
		reply.Content = append(reply.Content, message.TextBlock{Type: "text", Text: answer})
		return &reply
	}

	remaining := []rune(answer)
	for i := start; i <= lastText; i++ {
		block, ok := reply.Content[i].(message.TextBlock)
		if !ok {
			continue
		}
		count := min(utf8.RuneCountInString(block.Text), len(remaining))
		if i == lastText {
			count = len(remaining)
		}
		block.Text = string(remaining[:count])
		remaining = remaining[count:]
		reply.Content[i] = block
	}
	return &reply
}
