package controlplane

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestIncompleteChatInputReachesLaterTurns(t *testing.T) {
	const first = "Inspect the amber deployment."
	const committed = "The amber deployment looks healthy."
	const interrupted = "Use the blue window for subsequent checks."
	const draft = "This is an unfinished assistant draft."
	const failed = "Check the eastern region as well."
	const followup = "Continue the checks."
	const later = "Summarize the checks."
	const answered = "The checks are complete."

	started := make(chan struct{}, 1)
	model := recoveryFixtureModel(t, func(w http.ResponseWriter, r *http.Request) {
		request, ok := readRecoveryProviderRequest(t, w, r)
		if !ok {
			return
		}
		if !request.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"id":"title","choices":[{"index":0,"message":{"role":"assistant","content":"Deployment checks"},"finish_reason":"stop"}]}`)
			return
		}
		var prompt strings.Builder
		var current string
		for _, msg := range request.Messages {
			prompt.Write(msg.Content)
			if msg.Role == "user" {
				current = string(msg.Content)
			}
		}
		switch {
		case strings.Contains(current, first):
			writeRecoveryText(w, committed)
		case strings.Contains(current, interrupted):
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprintf(w, `data: {"id":"partial","choices":[{"index":0,"delta":{"content":%q}}]}`+"\n\n", draft)
			_ = http.NewResponseController(w).Flush()
			started <- struct{}{}
			<-r.Context().Done()
		case strings.Contains(current, failed):
			w.WriteHeader(http.StatusBadRequest)
		case strings.Contains(current, followup), strings.Contains(current, later):
			history := prompt.String()
			for _, preserved := range []string{committed, interrupted, failed, "status cancelled.", "status failed."} {
				if strings.Count(history, preserved) != 1 {
					t.Errorf("model history for %s did not retain %q once", current, preserved)
				}
			}
			if strings.Contains(history, draft) {
				t.Errorf("model history for %s retained unfinished assistant text", current)
			}
			writeRecoveryText(w, answered)
		default:
			t.Errorf("unexpected model input: %s", current)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	plane, _ := agentPlane(t, model)
	id, _ := plane.openConversation(t, "Deployment checks", "")
	path := "/conversations/" + id
	base := plane.base(surfaceOrg) + path
	submit := func(text string) string {
		t.Helper()
		status, body := plane.call(t, http.MethodPost, base+"/messages", map[string]string{
			"clientMessageId": uuid.NewString(), "text": text,
		})
		var accepted struct{ ExecutionID string }
		decodeInto(t, body, &accepted)
		if status != http.StatusAccepted || accepted.ExecutionID == "" {
			t.Fatalf("submitting %q = %d: %s", text, status, body)
		}
		return accepted.ExecutionID
	}

	submit(first)
	awaitChatMessages(t, plane, path+"/messages", 2)
	cancelled := submit(interrupted)
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled turn never reached the provider")
	}
	status, body := plane.call(t, http.MethodPost, base+"/executions/"+cancelled+"/cancel", nil)
	if status != http.StatusOK || !strings.Contains(body, `"status":"cancelled"`) {
		t.Fatalf("cancel = %d: %s", status, body)
	}
	broken := submit(failed)
	submit(followup)
	awaitChatMessages(t, plane, path+"/messages", 6)
	status, body = plane.call(t, http.MethodGet, base+"/executions/"+broken, nil)
	if status != http.StatusOK || !strings.Contains(body, `"status":"failed"`) {
		t.Fatalf("failed execution = %d: %s", status, body)
	}
	submit(later)
	awaitChatMessages(t, plane, path+"/messages", 8)
}
