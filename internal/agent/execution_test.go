package agent

import (
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
)

func TestCheckpointUsageIncludesCachedInput(t *testing.T) {
	state := &agent.AgentState{
		ReplyID: "reply",
		Context: []*message.Msg{
			{
				ID:   "reply",
				Role: message.RoleAssistant,
				Usage: &message.Usage{
					InputTokens:              12,
					OutputTokens:             3,
					CacheCreationInputTokens: 2,
					CacheInputTokens:         4,
				},
			},
		},
	}
	want := investigation.Usage{InputTokens: 18, OutputTokens: 3}
	if got := checkpointUsage(state); got != want {
		t.Fatalf("recovered usage = %+v, want %+v", got, want)
	}
}
