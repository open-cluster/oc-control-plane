package agent

import (
	"context"
	"errors"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

var errChatHistoryCompaction = errors.New("could not compact interrupted Chat input")

type chatHistoryCompaction struct{}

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
			history = append(history,
				message.UserMsg("user", previous.Text),
				message.UserMsg("user", "The reply to the preceding Message ended with status "+string(previous.Status)+"."),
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
