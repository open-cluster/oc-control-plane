package agent

import (
	"context"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
)

// GenerateChatTitle suggests a bounded title using the configured Chat model.
func GenerateChatTitle(ctx context.Context, chatModel model.ChatModel, modelSecret, input string) string {
	var options []model.CallOption
	if capable, ok := chatModel.(model.ThinkingDisabler); ok {
		options = append(options, capable.DisableThinkingOptions()...)
	}
	options = append(options, model.WithMaxTokens(64), model.WithTools(nil))
	reply, err := chatModel.Chat(ctx, []*message.Msg{
		message.NewMsg("title", message.RoleSystem, TitleInstructions),
		message.NewMsg("user", message.RoleUser, input),
	}, options...)
	if err != nil || reply == nil || reply.Error != nil ||
		reply.StopReason == model.StopReasonLength || reply.StopReason == model.StopReasonContentFilter {
		return ""
	}
	text := redactModelSecret(reply.GetTextContent(), modelSecretForms(modelSecret))
	return conversation.CleanAutomaticTitle(text)
}
