package controlplane

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/agent"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/google/uuid"
)

type smallerContextModel struct{ *eventContractModel }

func (*smallerContextModel) ContextSize() int { return 16000 }

func TestNativeObservationBudgetKeepsCompleteRecords(t *testing.T) {
	model := &eventContractModel{tool: "slack_list_channels", observation: make(chan message.ToolResultBlock, 1)}
	plane, vendor := agentPlane(t, &smallerContextModel{model})
	channels := make([]string, 90)
	for i := range channels {
		channels[i] = fmt.Sprintf(`{"id":"C%d","name":"incidents","topic":{"value":"%s %d"}}`, i, strings.Repeat("界", 300), i)
	}
	vendor.channels = `{"ok":true,"channels":[` + strings.Join(channels, ",") + `]}`
	if status, body := plane.createSlack(t, "Operations", "xoxb-good-token-1234"); status != http.StatusCreated {
		t.Fatal(body)
	}
	_, id := plane.openConversation(t, "Log review", "Check the final channel")
	result := plane.awaitInvestigation(t, id)
	var detail struct{ Runs []struct{ ID uuid.UUID } }
	decodeInto(t, result, &detail)
	if len(detail.Runs) != 1 {
		t.Fatal("missing Tool Run")
	}
	status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/tool-runs/"+detail.Runs[0].ID.String()+"/observation", nil)
	var retained struct {
		ObservationText string
		ModelClipped    bool
	}
	decodeInto(t, body, &retained)
	var original, projected struct {
		ToolRunID                      uuid.UUID
		Content                        []struct{ ID string }
		ModelClipped, RetentionClipped bool
	}
	if status != http.StatusOK || json.Unmarshal([]byte(retained.ObservationText), &original) != nil || original.RetentionClipped || len(original.Content) != len(channels) {
		t.Fatalf("expected all records, got %d", len(original.Content))
	}
	select {
	case observed := <-model.observation:
		if _, clipped := agent.TruncateToolResult(observed.GetOutputText(), 16000); clipped {
			t.Error("a single Tool result exceeds the model context window")
		}
		if err := json.Unmarshal([]byte(observed.GetOutputText()), &projected); err != nil {
			t.Fatalf("invalid native Tool result JSON: %v", err)
		}
	default:
		t.Fatal("no native Tool result")
	}
	records := projected.Content
	if !retained.ModelClipped || !projected.ModelClipped || projected.RetentionClipped || projected.ToolRunID != detail.Runs[0].ID || len(records) < 2 || len(records) >= len(channels) || records[0].ID != "C0" || records[len(records)-1].ID != "C89" {
		t.Fatalf("incorrect projection of %d records, got %d, clipped=%v", len(channels), len(records), retained.ModelClipped)
	}
}
