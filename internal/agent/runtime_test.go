package agent

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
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

func TestOpenRouterResolvesExactModelContextFromEndpoints(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		id     string
		status int
		want   int
	}{
		{name: "matched provider endpoints", id: "fixture/model", status: http.StatusOK, want: 32000},
		{name: "different model", id: "fixture/alias", status: http.StatusOK},
		{name: "unavailable catalog", id: "fixture/model", status: http.StatusBadGateway},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/models/fixture/model/endpoints" {
					t.Errorf("metadata request = %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(scenario.status)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"id": scenario.id, "name": "Fixture", "architecture": map[string]any{},
						"endpoints": []map[string]int{{"context_length": 64000}, {"context_length": 32000}},
					},
				})
			}))
			t.Cleanup(provider.Close)
			chat := newOpenRouterChatModel("fixture/model", "fixture", provider.URL, provider.Client())
			chat.resolveContextWindow(t.Context())
			if got := model.ResolveContextSize(chat, 0); got != scenario.want {
				t.Fatalf("resolved OpenRouter capacity = %d, want %d", got, scenario.want)
			}
		})
	}
}
