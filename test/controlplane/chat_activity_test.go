package controlplane

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func TestChatActivityPagesPastSnapshotOnFailedTurn(t *testing.T) {
	plane, _ := agentPlane(t, failedEventModel{})
	base := plane.base(surfaceOrg) + "/conversations"
	_, body := plane.call(t, http.MethodPost, base, map[string]string{"title": "Checkout"})
	var chat struct{ ID string }
	decodeInto(t, body, &chat)
	path := base + "/" + chat.ID
	_, body = plane.call(t, http.MethodPost, path+"/messages", map[string]string{"clientMessageId": uuid.NewString(), "text": "Inspect logs"})
	var accepted struct{ ExecutionID, EventsURL string }
	decodeInto(t, body, &accepted)
	stream := openSnapshotStream(t, plane, accepted.EventsURL)
	defer func() { _ = stream.Body.Close() }()
	if _, err := io.Copy(io.Discard, stream.Body); err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(t.Context()) }()
	_, err = conn.Exec(t.Context(), `INSERT INTO investigation_tool_run
 (org_id,execution_id,tool,arguments,window_from,window_until,started_at,finished_at,outcome,error,model_clipped)
 SELECT org_id,execution_id,'inspect_logs','{"value":"private-input"}',now(),now(),now()-interval '1 second',now(),2,'private-error',true
 FROM agent_execution CROSS JOIN generate_series(1,35) WHERE execution_id=$1`, accepted.ExecutionID)
	if err != nil {
		t.Fatal(err)
	}
	runsPath := path + "/executions/" + accepted.ExecutionID + "/tool-runs"
	status, history := plane.call(t, http.MethodGet, path+"/messages", nil)
	if status != http.StatusOK || !strings.Contains(history, `"executionStatus":"failed"`) || !strings.Contains(history, `"executionReason":"model_error"`) {
		t.Fatalf("missing execution outcome: %s", history)
	}
	seen := map[string]bool{}
	after := ""
	for range 3 {
		pageURL := runsPath + "?limit=16"
		if after != "" {
			pageURL += "&cursor=" + url.QueryEscape(after)
		}
		status, raw := plane.call(t, http.MethodGet, pageURL, nil)
		if status != http.StatusOK || strings.Contains(raw, "private-") {
			t.Fatalf("unsafe or missing activity page: %d %.150s", status, raw)
		}
		var page struct {
			Items []struct {
				ToolRunID, Tool, Status string
				ModelClipped            bool
				StartedAt, FinishedAt   string
			}
			Next string
		}
		decodeInto(t, raw, &page)
		var serialized map[string]any
		decodeInto(t, raw, &serialized)
		if err := serializedSchema(t, "ExecutionToolRunPage").Validate(serialized); err != nil {
			t.Fatal(err)
		}
		if len(page.Items) > 16 {
			t.Fatal("unbounded activity")
		}
		for _, run := range page.Items {
			if run.ToolRunID == "" || seen[run.ToolRunID] || !run.ModelClipped || run.Status != "failed" || run.Tool != "inspect_logs" || run.StartedAt == "" || run.FinishedAt == "" {
				t.Fatalf("incorrect history: %+v", run)
			}
			seen[run.ToolRunID] = true
		}
		after = page.Next
		if after == "" {
			break
		}
	}
	if after != "" || len(seen) != 35 {
		t.Fatalf("received %d unique Tool Runs", len(seen))
	}
	if code, _ := plane.call(t, http.MethodGet, path+"/executions/"+uuid.NewString()+"/tool-runs", nil); code != http.StatusNotFound {
		t.Fatalf("unknown execution = %d", code)
	}
	restore := plane.switchOrganization(t, neighbourOrg)
	defer restore()
	if code, _ := plane.call(t, http.MethodGet, runsPath, nil); code != http.StatusNotFound {
		t.Fatalf("foreign activity = %d", code)
	}
}
