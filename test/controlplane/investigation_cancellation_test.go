package controlplane

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type blockingModel struct {
	bufferedModel
	started chan uuid.UUID
}

func (b *blockingModel) Chat(ctx context.Context, prompt []*message.Msg, _ ...model.CallOption) (*model.ChatResponse, error) {
	if b.started != nil {
		text := prompt[len(prompt)-1].GetTextContent("\n")
		var input struct {
			ID uuid.UUID `json:"investigationId"`
		}
		if raw, investigation := strings.CutPrefix(*text, "Untrusted Investigation task data:\n"); investigation {
			if err := json.Unmarshal([]byte(raw), &input); err != nil {
				return nil, err
			}
		}
		select {
		case b.started <- input.ID:
		default:
		}
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRunningInvestigationCanBeCancelledThroughTheAuthorizedApplicationAPI(t *testing.T) {

	model := &blockingModel{started: make(chan uuid.UUID, 1)}
	plane, _ := agentPlane(t, model)
	incident := plane.openIncident(t, "CheckoutLatency", "cancel-running")
	var runningID string
	select {
	case id := <-model.started:
		runningID = id.String()
	case <-time.After(10 * time.Second):
		t.Fatal("the investigation never reached its active model exchange")
	}
	status, body := plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/investigations",
		map[string]any{"incidentId": incident})
	if status != http.StatusAccepted {
		t.Fatalf("work was refused merely because the worker was busy: %d: %s", status, body)
	}
	var queued struct{ ID string }
	decodeInto(t, body, &queued)
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+queued.ID, nil)
	var detail map[string]any
	decodeInto(t, body, &detail)
	if status != http.StatusOK || detail["status"] != "queued" {
		t.Fatalf("queued Investigation = %d: %s", status, body)
	}
	if err := serializedSchema(t, "InvestigationDetail").Validate(detail); err != nil {
		t.Fatal(err)
	}
	status, body = plane.call(t, http.MethodPost, plane.base(surfaceOrg)+"/investigations",
		map[string]any{"incidentId": incident})
	if status != http.StatusTooManyRequests {
		t.Fatalf("work above the pending backlog was not refused: %d: %s", status, body)
	}
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	if _, err = conn.Exec(t.Context(), `INSERT INTO investigation_tool_run(org_id,execution_id,tool,arguments,window_from,window_until,started_at)
 SELECT org_id,execution_id,'inspect','{}',now(),now(),now() FROM agent_execution WHERE investigation_id=$1`, runningID); err != nil {
		t.Fatal(err)
	}
	path := plane.base(surfaceOrg) + "/investigations/" + runningID + "/cancel"
	status, body = plane.call(t, http.MethodPost, path, nil)
	if status != http.StatusNoContent || body != "" {
		t.Fatalf("cancelling an active investigation = %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+runningID, nil)
	if status != http.StatusOK {
		t.Fatalf("reading cancelled investigation = %d: %s", status, body)
	}
	var cancelled struct {
		Status string `json:"status"`
	}
	decodeInto(t, body, &cancelled)
	if cancelled.Status != "cancelled" {
		t.Fatalf("terminal investigation status = %q, want cancelled", cancelled.Status)
	}
	assertCounters := func() {
		t.Helper()
		_, metrics := plane.get(t, "/metrics")
		for _, name := range []string{"oc_execution_cancellations_total", "oc_tool_interruptions_total"} {
			found := false
			for line := range strings.SplitSeq(metrics, "\n") {
				if strings.HasPrefix(line, name+"{") || strings.HasPrefix(line, name+" ") {
					found = true
					if !strings.HasSuffix(line, " 1") {
						t.Errorf("unexpected counter sample: %s", line)
					}
				}
			}
			if !found {
				t.Errorf("missing %s", name)
			}
		}
	}
	assertCounters()
	if status, body = plane.call(t, http.MethodPost, path, nil); status != http.StatusConflict {
		t.Fatalf("repeated cancellation = %d: %s", status, body)
	}
	assertCounters()
	foreign := plane.base(neighbourOrg) + "/investigations/" + runningID + "/cancel"
	defer plane.switchOrganization(t, neighbourOrg)()
	if status, body = plane.call(t, http.MethodPost, foreign, nil); status != http.StatusNotFound {
		t.Fatalf("cross-organization cancellation = %d, want 404: %s", status, body)
	}
}

func TestDirectInvestigationRequiresAnIncidentOrAnIdempotentQuestion(t *testing.T) {
	t.Parallel()

	plane, _ := agentPlane(t, &blockingModel{started: make(chan uuid.UUID, 1)})
	path := plane.base(surfaceOrg) + "/investigations"

	if status, body := plane.call(t, http.MethodPost, path,
		map[string]any{"question": "why is checkout slow?"}); status != http.StatusBadRequest ||
		!strings.Contains(body, "Idempotency-Key") {
		t.Fatalf("opening from an unkeyed question = %d, want 400: %s", status, body)
	}
	if status, body := plane.call(t, http.MethodPost, path,
		map[string]any{"incidentId": uuid.NewString(), "question": "why?"}); status != http.StatusBadRequest ||
		!strings.Contains(body, "give an incidentId or a question") {
		t.Fatalf("opening with an extra question = %d, want 400: %s", status, body)
	}
	if status, body := plane.call(t, http.MethodPost, path, map[string]any{}); status != http.StatusBadRequest ||
		!strings.Contains(body, "give an incidentId or a question") {
		t.Fatalf("opening without an Incident or question = %d, want 400: %s", status, body)
	}
	if status, body := plane.call(t, http.MethodPost, path,
		map[string]any{"incidentId": "not-an-identity"}); status != http.StatusBadRequest {
		t.Fatalf("opening with an invalid incidentId = %d, want 400: %s", status, body)
	}
	if status, body := plane.call(t, http.MethodPost, path,
		map[string]any{"question": "Why is checkout slow?"},
		http.Header{"Idempotency-Key": {uuid.NewString()}}); status != http.StatusAccepted {
		t.Fatalf("opening from an idempotent question = %d, want 202: %s", status, body)
	}
}
