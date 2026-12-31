package controlplane

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	storage "github.com/open-cluster/oc-control-plane/internal/store/postgres"
)

func TestInvestigationStatusFollowsTheExecutionLeaseThroughRecovery(t *testing.T) {
	ctx := context.Background()
	agent := &blockingModel{started: make(chan uuid.UUID, 1)}
	plane, _ := agentPlane(t, agent)
	_, active := plane.openConversation(t, "hold the worker", "first question")
	select {
	case <-agent.started:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not claim the first turn")
	}
	_, id := plane.openConversation(t, "Investigation lifecycle", "second question")
	assertList := func(filter, search, expected string) {
		t.Helper()
		path := plane.base(surfaceOrg) + "/investigations?status=" + filter
		if search != "" {
			path += "&search=" + search
		}
		status, body := plane.call(t, http.MethodGet, path, nil)
		var page struct {
			Items []struct{ ID, Status string }
		}
		decodeInto(t, body, &page)
		if status != http.StatusOK || len(page.Items) != 1 || page.Items[0].ID != expected || page.Items[0].Status != filter {
			t.Fatalf("filter %s returned %d %s, want only %s", filter, status, body, expected)
		}
	}
	assertList("running", "", active)
	assertList("queued", "", id)
	assertStatus := func(want string) {
		t.Helper()
		status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+id, nil)
		var read struct{ Status string }
		decodeInto(t, body, &read)
		if status != http.StatusOK || read.Status != want {
			t.Fatalf("Investigation status = %d %q, want %q: %s", status, read.Status, want, body)
		}
	}
	assertStatus("queued")
	database, err := storage.OpenDatabase(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(database.Close)
	org, claimed, err := database.ClaimNextAgentExecution(ctx, time.Minute)
	if err != nil || claimed.InvestigationID.String() != id {
		t.Fatalf("claim = %+v err=%v", claimed, err)
	}
	assertStatus("running")
	pool, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pool.Close(ctx) })
	if _, err := pool.Exec(ctx, `UPDATE agent_execution SET lease_expires_at = now() - interval '1 minute' WHERE org_id = $1 AND execution_id = $2`, org, claimed.ID); err != nil {
		t.Fatal(err)
	}
	assertStatus("running")
	// A retained Investigation status cannot override a current lease.
	var priorStatus *int16
	if err := pool.QueryRow(ctx, `SELECT status FROM investigation WHERE org_id = $1 AND investigation_id = $2`, org, claimed.InvestigationID).Scan(&priorStatus); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE investigation SET status = 3, concluded_at = now(), error = 'retained failure'
		WHERE org_id = $1 AND investigation_id = $2`, org, claimed.InvestigationID); err != nil {
		t.Fatal(err)
	}
	assertStatus("running")
	assertList("running", "second", id)
	if _, err := pool.Exec(ctx, `UPDATE investigation SET status = $3, concluded_at = NULL, error = ''
		WHERE org_id = $1 AND investigation_id = $2`, org, claimed.InvestigationID, priorStatus); err != nil {
		t.Fatal(err)
	}

	resumed, err := database.ClaimAgentExecution(ctx, org, claimed.ID, time.Minute)
	if err != nil || resumed.LeaseToken == claimed.LeaseToken {
		t.Fatalf("recovery = %+v: %v", resumed, err)
	}
	assertStatus("running")
	if err := database.FinishAgentExecution(ctx, org, resumed, execution.Failed, "", nil, investigation.Usage{}); err != nil {
		t.Fatal(err)
	}
	assertStatus("failed")
	assertList("failed", "", id)
	for _, terminal := range []string{"completed", "cancelled"} {
		if _, err := pool.Exec(ctx, `UPDATE agent_execution SET status = $3
			WHERE org_id = $1 AND execution_id = $2`, org, claimed.ID, terminal); err != nil {
			t.Fatal(err)
		}
		want := terminal
		if terminal == "completed" {
			want = "concluded"
		}
		assertStatus(want)
		assertList(want, "", id)
	}
}
