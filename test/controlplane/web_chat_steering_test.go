package controlplane

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/integrations"
)

func TestChatSteeringUsesTheActiveTurnAndPreservesQueuedInput(t *testing.T) {
	const first = "Inspect the rollout"
	const queued = "A separate question about billing"
	const duringModel = "Focus the rollout on the West region"
	const duringTool = "Exclude canary traffic"
	modelStarted, releaseModel := make(chan struct{}), make(chan struct{})
	toolStarted, releaseTool := make(chan struct{}), make(chan struct{})
	applied, releaseReply := make(chan struct{}), make(chan struct{})

	metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(toolStarted)
		select {
		case <-releaseTool:
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(metrics.Close)
	var calls atomic.Int32
	model := recoveryFixtureModel(t, func(w http.ResponseWriter, r *http.Request) {
		got, ok := readRecoveryProviderRequest(t, w, r)
		if !ok {
			return
		}
		call := calls.Add(1)
		var user strings.Builder
		var toolResult bool
		for _, msg := range got.Messages {
			if msg.Role == "user" {
				user.Write(msg.Content)
			}
			toolResult = toolResult || (msg.Role == "tool" && msg.ToolCallID == "steering-metrics")
		}
		text := user.String()
		switch {
		case call == 1 && strings.Contains(text, first) && got.offers("prometheus_query"):
			close(modelStarted)
			select {
			case <-releaseModel:
				writeRecoveryTool(w, true, "steering-metrics", "prometheus_query", `{"input":{"query":"up","mode":"instant"}}`)
			case <-r.Context().Done():
			}
		case call == 2 && toolResult && strings.Count(text, duringModel) == 1 &&
			strings.Count(text, duringTool) == 1 && !strings.Contains(text, queued):
			close(applied)
			select {
			case <-releaseReply:
				writeRecoveryText(w, "Rollout scoped to West.")
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
		case call == 3 && toolResult && strings.Count(text, duringModel) == 1 &&
			strings.Count(text, duringTool) == 1 && strings.Count(text, queued) == 1:
			writeRecoveryText(w, "Billing checked separately.")
		default:
			t.Errorf("model request %d did not preserve the active and queued inputs: %s", call, text)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	plane, _ := agentPlane(t, model)
	org := uuid.MustParse(surfaceOrg)
	db := openDatabase(t, plane.dsn)
	signed, err := db.SessionByToken(t.Context(), session.Digest(session.Token(plane.sessionCookie)))
	if err != nil {
		t.Fatal(err)
	}
	principal, err := authz.NewPrincipal(signed.User.ID, signed.Session.ID, signed.User.DisplayName, signed.User.Email, signed.Membership)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateIntegration(t.Context(), principal, org, integrations.NewIntegration{
		Provider: "prometheus", Name: "Rollout metrics",
		Configuration: map[string]any{"url": metrics.URL},
		Verification:  &integrations.Verification{Status: integrations.StatusVerified, Grants: []string{"prometheus:query"}},
	}); err != nil {
		t.Fatal(err)
	}

	chat, _ := plane.openConversation(t, "Rollout steering", "")
	path := "/conversations/" + chat
	base := plane.base(surfaceOrg) + path
	active := postSteeringFixtureMessage(t, plane, base, first)
	select {
	case <-modelStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the first model request did not start")
	}
	followup := postSteeringFixtureMessage(t, plane, base, queued)
	steer := base + "/executions/" + active + "/steer"
	file := uploadChatFile(t, plane, "scope.txt", []byte(duringModel))
	firstInput := map[string]any{"clientMessageId": uuid.NewString(), "attachmentIds": []uuid.UUID{file.ID}}
	if status, body := plane.call(t, http.MethodPost, base+"/executions/"+followup+"/steer", firstInput); status != http.StatusConflict {
		t.Fatalf("steer against the queued turn = %d: %s", status, body)
	}
	var sequence int64
	for range 2 {
		status, body := plane.call(t, http.MethodPost, steer, firstInput)
		var accepted struct {
			Sequence       int64
			SteeringStatus string
		}
		decodeInto(t, body, &accepted)
		if status != http.StatusAccepted || accepted.Sequence < 1 ||
			accepted.SteeringStatus != "accepted" || strings.Contains(body, `"attachments"`) ||
			(sequence != 0 && accepted.Sequence != sequence) {
			t.Fatalf("steer during inference = %d: %s", status, body)
		}
		sequence = accepted.Sequence
	}
	assertRevision := func(want int64) {
		t.Helper()
		status, body := plane.call(t, http.MethodGet, base+"/executions/"+active, nil)
		var snapshot struct {
			Status           string
			SteeringRevision int64
		}
		decodeInto(t, body, &snapshot)
		if status != http.StatusOK || snapshot.Status != "running" || snapshot.SteeringRevision != want {
			t.Fatalf("running steering revision = %d: %s", status, body)
		}
	}
	assertRevision(1)
	close(releaseModel)
	select {
	case <-toolStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the authorized Tool did not start")
	}
	status, body := plane.call(t, http.MethodPost, steer,
		map[string]string{"clientMessageId": uuid.NewString(), "text": duringTool})
	if status != http.StatusAccepted {
		t.Fatalf("steer during Tool execution = %d: %s", status, body)
	}
	close(releaseTool)
	select {
	case <-applied:
	case <-time.After(10 * time.Second):
		t.Fatal("the model did not receive applied steering")
	}
	assertRevision(4)
	close(releaseReply)
	awaitChatMessages(t, plane, path+"/messages", 6)
	status, body = plane.call(t, http.MethodGet, base+"/messages", nil)
	if status != http.StatusOK || strings.Count(body, `"steeringStatus":"applied"`) != 2 || calls.Load() != 3 {
		t.Fatalf("completed Chat history = %d: %s (model calls %d)", status, body, calls.Load())
	}
	if status, body := plane.call(t, http.MethodPost, steer, firstInput); status != http.StatusAccepted ||
		!strings.Contains(body, "\"steeringStatus\":\"applied\"") {
		t.Fatalf("replaying applied steering after completion = %d: %s", status, body)
	}
	firstInput["clientMessageId"] = uuid.NewString()
	if status, body := plane.call(t, http.MethodPost, steer, firstInput); status != http.StatusConflict {
		t.Fatalf("new steering against a terminal turn = %d: %s", status, body)
	}
}

func postSteeringFixtureMessage(t *testing.T, plane *integrationPlane, base, text string) string {
	t.Helper()
	status, body := plane.call(t, http.MethodPost, base+"/messages",
		map[string]string{"clientMessageId": uuid.NewString(), "text": text})
	if status != http.StatusAccepted {
		t.Fatalf("Chat admission = %d: %s", status, body)
	}
	var reply struct{ ExecutionID string }
	decodeInto(t, body, &reply)
	return reply.ExecutionID
}

func TestLateChatSteeringHasAnExplicitOutcome(t *testing.T) {
	for _, example := range []struct {
		name          string
		interrupt     bool
		visible       int
		outcomeMarker string
	}{
		{name: "completion", visible: 5, outcomeMarker: "was not applied to that reply"},
		{name: "cancellation", interrupt: true, visible: 4, outcomeMarker: "ended with status cancelled"},
	} {
		t.Run(example.name, func(t *testing.T) {
			const late = "Narrow the earlier question to a single region"
			const queued = "Now inspect errors separately"
			started, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			model := recoveryFixtureModel(t, func(w http.ResponseWriter, r *http.Request) {
				request, ok := readRecoveryProviderRequest(t, w, r)
				if !ok {
					return
				}
				if calls.Add(1) == 1 {
					close(started)
					select {
					case <-release:
						writeRecoveryText(w, "The earlier reply finished.")
					case <-r.Context().Done():
					}
					return
				}
				var user strings.Builder
				for _, message := range request.Messages {
					if message.Role == "user" {
						user.Write(message.Content)
					}
				}
				text := user.String()
				if strings.Count(text, late) != 1 || strings.Count(text, queued) != 1 || !strings.Contains(text, example.outcomeMarker) {
					t.Errorf("later turn lost the instruction or its outcome: %s", text)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				writeRecoveryText(w, "The queued question reached a separate reply.")
			})
			plane, _ := agentPlane(t, model)
			chat, _ := plane.openConversation(t, "Late steering", "")
			path := "/conversations/" + chat
			base := plane.base(surfaceOrg) + path
			active := postSteeringFixtureMessage(t, plane, base, "Inspect the earlier release")
			select {
			case <-started:
			case <-time.After(10 * time.Second):
				t.Fatal("the first model request did not start")
			}
			target := base + "/executions/" + active
			input := map[string]string{"clientMessageId": uuid.NewString(), "text": late}
			if status, body := plane.call(t, http.MethodPost, target+"/steer", input); status != http.StatusAccepted {
				t.Fatalf("late steering = %d: %s", status, body)
			}
			postSteeringFixtureMessage(t, plane, base, queued)
			if example.interrupt {
				if status, body := plane.call(t, http.MethodPost, target+"/cancel", nil); status != http.StatusOK {
					t.Fatalf("cancel = %d: %s", status, body)
				}
			}
			close(release)
			awaitChatMessages(t, plane, path+"/messages", example.visible)
			status, body := plane.call(t, http.MethodGet, base+"/messages", nil)
			if status != http.StatusOK || strings.Count(body, `"steeringStatus":"unapplied"`) != 1 {
				t.Fatalf("history must preserve one unapplied instruction: %d %s", status, body)
			}
			if status, body := plane.call(t, http.MethodPost, target+"/steer", input); status != http.StatusAccepted ||
				!strings.Contains(body, "\"steeringStatus\":\"unapplied\"") {
				t.Fatalf("replaying accepted late steering = %d: %s", status, body)
			}
			input["text"] = "A different instruction"
			if status, body := plane.call(t, http.MethodPost, target+"/steer", input); status != http.StatusConflict {
				t.Fatalf("reusing a settled steering identity for different content = %d: %s", status, body)
			}
		})
	}
}
