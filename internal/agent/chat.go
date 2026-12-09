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
	"github.com/open-cluster/oc-control-plane/internal/conversation"
	executionstate "github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

var errChatHistoryCompaction = errors.New("could not compact interrupted Chat input")

type chatHistoryCompaction struct{}

func (r claimedReply) runChat(processCtx, leaseCtx, runCtx context.Context, stop context.CancelFunc, profile ExecutionProfile) error {
	input := profile.Input
	if input == nil {
		input = func(ctx context.Context) (string, error) {
			return prepareChatInput(ctx, r.db, r.org, r.execution, r.runtime, profile.Model)
		}
	}
	saveDraft := func(ctx context.Context, text string) error {
		return r.db.SaveChatDraft(ctx, r.org, r.execution, text)
	}
	var askUser func(event.RequireExternalExecutionEvent) (bool, error)
	if profile.Toolkit != nil && profile.Toolkit.Get("AskUser") != nil {
		secretForms := modelSecretForms(r.modelSecret)
		askUser = func(request event.RequireExternalExecutionEvent) (bool, error) {
			return handleAskUser(runCtx, r.runtime, r.lifecycle.AgentStateSaver, request, secretForms)
		}
	}
	runCtx = agent.WithThreadInput(runCtx, uint64(r.execution.MessageSequence))
	checkpoint, usage, err := r.runNativeReply(processCtx, leaseCtx, runCtx, stop, input, saveDraft, askUser)
	if checkpoint == nil {
		return err
	}
	return finishChatReply(leaseCtx, r.db, r.org, r.execution, checkpoint, usage, r.modelSecret)
}

func prepareChatInput(ctx context.Context, db *storage.Database, org uuid.UUID,
	claim storage.AgentExecution, runtime *agent.UnifiedAgent, chatModel model.ChatModel,
) (string, error) {
	compactCtx := context.WithValue(ctx, chatHistoryCompaction{}, true)
	var after int64
	for {
		input, err := db.AgentChatInput(ctx, org, claim, after)
		if err != nil {
			return "", err
		}

		// Each interrupted turn contributes its original input and a separate outcome marker.
		history := make([]*message.Msg, 0, 2*len(input.Interrupted))
		for _, previous := range input.Interrupted {
			marker := "The reply to the preceding Message ended with status " + string(previous.Status) + "."
			if previous.UnappliedSteering {
				marker = "The preceding steering Message belonged to an earlier completed turn and was not applied to that reply."
			}
			history = append(history,
				message.UserMsg("user", previous.Text),
				message.UserMsg("user", marker),
			)
		}
		if len(history) != 0 {
			currentTokens := chatModel.CountTokens([]*message.Msg{message.UserMsg("user", input.Text)}, nil)
			for i := 0; i < len(history); i += 2 {
				if err := runtime.Observe(ctx, history[i:i+2]); err != nil {
					return "", err
				}
				view := runtime.ThreadView()
				compactAt := view.CompactAt
				if compactAt == 0 {
					compactAt = 8192
				}
				if view.InputTokens+currentTokens >= compactAt {
					if _, err := runtime.CompactStrict(compactCtx, agent.CompactStrictOptions{}); err != nil {
						return "", errChatHistoryCompaction
					}
				}
			}
		}
		if input.NextSequence == 0 {
			return input.Text, nil
		}
		after = input.NextSequence
	}
}

func finishChatReply(ctx context.Context, db *storage.Database, org uuid.UUID, execution storage.AgentExecution,
	checkpoint *agent.AgentState, usage investigation.Usage, modelSecret string,
) error {
	index, start := terminalReply(checkpoint)
	if index < 0 {
		return failAgentExecution(ctx, db, org, execution, usage)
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
	if strings.TrimSpace(reply) == "" || utf8.RuneCountInString(reply) > conversation.MaxMessageTextLength {
		return failAgentExecution(ctx, db, org, execution, usage)
	}
	var promoted []*agent.AgentState
	if reply != native {
		checkpoint.Context[index] = replaceFinalReply(nativeMessage, start, reply)
		promoted = append(promoted, checkpoint)
	}
	err := db.FinishAgentExecution(ctx, org, execution, executionstate.Completed, reply, nil, usage, promoted...)
	if errors.Is(err, authz.ErrNotAMember) || errors.Is(err, storage.ErrAgentToolRunUnavailable) {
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
