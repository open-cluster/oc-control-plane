package agent

import (
	"net/http"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
)

type contextSizedModel struct {
	model.ChatModel
	window int
}

func (m contextSizedModel) ContextSize() int { return m.window }

func TestAgentUsesModelContextWindow(t *testing.T) {
	unknown := newOpenRouterChatModel("fixture/unknown-context", "fixture", "", http.DefaultClient)
	for _, test := range []struct {
		name     string
		model    model.ChatModel
		override int
		window   int
	}{
		{name: "unknown", model: unknown, window: 128_000},
		{name: "known", model: contextSizedModel{ChatModel: unknown, window: 64_000}, window: 64_000},
		{name: "explicit fixture override", model: unknown, override: 2048, window: 2048},
	} {
		t.Run(test.name, func(t *testing.T) {
			runtime, err := NewAgent(Config{
				Name:            "chat",
				SessionID:       "fixture",
				Model:           test.model,
				Context:         agent.ContextConfig{ContextSize: test.override},
				ToolConcurrency: 1,
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			view := runtime.ThreadView()
			if view.Window != test.window || view.CompactAt != int(float64(test.window)*0.8) {
				t.Fatalf("context window = %d, compact at = %d; want window %d and native threshold", view.Window, view.CompactAt, test.window)
			}
		})
	}
}
