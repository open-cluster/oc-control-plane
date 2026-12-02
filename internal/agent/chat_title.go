package agent

import (
	"context"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
)

const titleTimeout = 5 * time.Second

func (w Workers) generateChatTitle(ctx context.Context, org, id uuid.UUID, input string) {
	var options []model.CallOption
	if capable, ok := w.Model.(model.ThinkingDisabler); ok {
		options = append(options, capable.DisableThinkingOptions()...)
	}
	options = append(options, model.WithMaxTokens(64), model.WithTools(nil))
	reply, err := w.Model.Chat(ctx, []*message.Msg{
		message.NewMsg("title", message.RoleSystem, TitleInstructions),
		message.NewMsg("user", message.RoleUser, input),
	}, options...)
	if err != nil || reply == nil || reply.Error != nil ||
		reply.StopReason == model.StopReasonLength || reply.StopReason == model.StopReasonContentFilter {
		return
	}
	text := redactModelSecret(reply.GetTextContent(), modelSecretForms(w.ModelSecret))
	if title := conversation.CleanAutomaticTitle(text); title != "" {
		_ = w.Database.SetAutomaticChatTitle(ctx, org, id, conversation.FallbackTitle(input), title)
	}
}
