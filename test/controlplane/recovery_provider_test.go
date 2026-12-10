package controlplane

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"

	"github.com/open-cluster/oc-control-plane/internal/agent"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

type recoveryProviderRequest struct {
	Stream bool
	Tools  []struct {
		Function struct{ Name string }
	}
	Messages []struct {
		Role       string
		Content    json.RawMessage
		ToolCallID string `json:"tool_call_id"`
	}
}

func (request recoveryProviderRequest) offers(name string) bool {
	for _, tool := range request.Tools {
		if tool.Function.Name == name {
			return true
		}
	}
	return false
}

func readRecoveryProviderRequest(t *testing.T, w http.ResponseWriter, r *http.Request) (recoveryProviderRequest, bool) {
	t.Helper()
	var request recoveryProviderRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		t.Error(err)
		w.WriteHeader(http.StatusBadRequest)
		return request, false
	}
	return request, true
}

func recoveryFixtureModel(t *testing.T, serve http.HandlerFunc) model.ChatModel {
	t.Helper()
	provider := httptest.NewServer(serve)
	t.Cleanup(provider.Close)
	chat, err := agent.NewChatModel(t.Context(), config.Config{
		ModelProvider: "openrouter",
		ModelName:     "fixture",
		ModelAPIKey:   "scripted-model-key",
	}, provider.URL, 0)
	if err != nil {
		t.Fatal(err)
	}
	return chat
}

func writeRecoveryText(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = fmt.Fprintf(w, `data: {"id":"reply","choices":[{"index":0,"delta":{"content":%q},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n", text)
}

func writeRecoveryTool(w http.ResponseWriter, stream bool, id, name, arguments string) {
	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, `data: {"id":"reply","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":"tool_calls"}]}`+"\n\ndata: [DONE]\n\n", id, name, arguments)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"id":"reply","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":%q,"type":"function","function":{"name":%q,"arguments":%q}}]},"finish_reason":"tool_calls"}]}`, id, name, arguments)
}
