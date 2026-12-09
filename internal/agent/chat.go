package agent

import (
	"context"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"

	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func prepareChatInput(ctx context.Context, db *storage.Database, org uuid.UUID,
	claim storage.AgentExecution, runtime *agent.UnifiedAgent,
) (string, error) {
	input, err := db.AgentChatInput(ctx, org, claim)
	if err != nil {
		return "", err
	}
	if len(input.Interrupted) == 0 {
		return input.Text, nil
	}

	// Observe between replies so the next recovery checkpoint records the
	// reconciled Messages with the new reply's input and recovery state.
	// Each interrupted turn contributes its original input and a separate outcome marker.
	history := make([]*message.Msg, 0, 2*len(input.Interrupted))
	for _, previous := range input.Interrupted {
		history = append(history,
			message.UserMsg("user", previous.Text),
			message.UserMsg("user", "The reply to the preceding Message ended with status "+string(previous.Status)+"."),
		)
	}
	return input.Text, runtime.Observe(ctx, history)
}
