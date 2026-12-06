package controlplane

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/config"
)

func TestSlackChatSurvivesAProcessRestart(t *testing.T) {
	vendor := newVendorFake(t, "xoxb-durable-question")
	started := make(chan struct{}, 2)
	model := recoveryFixtureModel(t, func(w http.ResponseWriter, r *http.Request) {
		if _, ok := readRecoveryProviderRequest(t, w, r); !ok {
			return
		}
		started <- struct{}{}
		<-r.Context().Done()
	})
	plane := startSlackEventPlaneWithOptions(t, vendor, app.Options{Model: model})
	plane.connectWorkspace(t)
	event := mention("<@U0BOT> what happened?", "C0DURABLE", "1700000100.1", "", "U9SRE")
	if status, body := plane.deliverEvent(t, event); status != http.StatusAccepted {
		t.Fatalf("accepted Slack question = %d: %s", status, body)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	waitForModel := func(stage string) {
		t.Helper()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatalf("Slack model did not start %s", stage)
		}
	}
	connection, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(context.Background()) }()
	var executionID, lease string
	for {
		err = connection.QueryRow(ctx, `SELECT execution_id::text, lease_token::text FROM agent_execution
			WHERE org_id = $1 AND conversation_id IS NOT NULL AND status = 'running'`, surfaceOrg).Scan(&executionID, &lease)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Slack execution never claimed: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
	waitForModel("before restart")
	plane.shutdown()
	if _, err := connection.Exec(ctx, `UPDATE agent_execution SET lease_expires_at = now() - interval '1 second'
		WHERE org_id = $1 AND execution_id = $2`, surfaceOrg, executionID); err != nil {
		t.Fatal(err)
	}
	address := freeAddress(t)
	startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = plane.dsn
		cfg.HTTPListenAddress = address
		cfg.SlackSigningSecret = slackSigningSecret
	}, app.Options{Model: model, SlackAPIURL: vendor.URL})

	plane.intake = address
	if status, body := plane.deliverEvent(t, event); status != http.StatusOK {
		t.Fatalf("redelivering an accepted question = %d: %s", status, body)
	}
	waitForModel("after restart")
	for {
		var messages, executions, investigations int
		var currentLease string
		err = connection.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM conversation_message WHERE org_id = $1),
			(SELECT count(*) FROM agent_execution WHERE org_id = $1),
			(SELECT count(*) FROM investigation WHERE org_id = $1),
			coalesce((SELECT lease_token::text FROM agent_execution WHERE org_id = $1 AND execution_id = $2), '')
			`, surfaceOrg, executionID).Scan(&messages, &executions, &investigations, &currentLease)
		if err == nil && currentLease != "" && currentLease != lease {
			if messages != 1 || executions != 1 || investigations != 0 {
				t.Fatalf("Slack restart produced %d Messages, %d executions and %d Investigations", messages, executions, investigations)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Slack execution was not reclaimed after restart: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func TestConversationFollowupRefusalPreservesActiveAndQueuedWork(t *testing.T) {
	agent := &blockingModel{started: make(chan uuid.UUID, 1)}
	plane, _ := agentPlane(t, agent)
	conversationID, _ := plane.openConversation(t, "durable queued Conversation", "")
	path := plane.base(surfaceOrg) + "/conversations/" + conversationID
	initial := map[string]any{"clientMessageId": uuid.NewString(), "text": "first question"}
	status, body := plane.call(t, http.MethodPost, path+"/messages", initial)
	if status != http.StatusAccepted {
		t.Fatalf("submitting first Message = %d: %s", status, body)
	}
	var admitted struct{ ExecutionID string }
	decodeInto(t, body, &admitted)
	select {
	case <-agent.started:
	case <-time.After(10 * time.Second):
		t.Fatal("initial Chat reply was not claimed")
	}
	status, body = plane.call(t, http.MethodPost, path+"/messages",
		map[string]any{"clientMessageId": uuid.NewString(), "text": "queued follow-up"})
	if status != http.StatusAccepted || !strings.Contains(body, `"status":"queued"`) {
		t.Fatalf("queueing follow-up before downgrade = %d: %s", status, body)
	}
	plane.shutdown()

	apiAddress := freeAddress(t)
	restarted := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = plane.dsn
		cfg.HTTPListenAddress = apiAddress
		cfg.MaxPendingInvestigations = 1
	}, app.Options{})
	restarted.sessionCookie = plane.sessionCookie
	withoutAgent := &integrationPlane{controlPlane: restarted, api: apiAddress, dsn: plane.dsn}
	restartedPath := withoutAgent.base(surfaceOrg) + "/conversations/" + conversationID

	database, err := pgx.Connect(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(context.Background()) }()
	snapshot := func() string {
		t.Helper()
		var state string
		err := database.QueryRow(context.Background(), `SELECT jsonb_build_object(
			'conversation', (SELECT to_jsonb(c) FROM conversation c
			 WHERE c.org_id = $1 AND c.conversation_id = $2),
			'messages', (SELECT coalesce(jsonb_agg(to_jsonb(m) ORDER BY m.sequence), '[]'::jsonb)
			 FROM conversation_message m WHERE m.org_id = $1 AND m.conversation_id = $2),
			'investigations', (SELECT coalesce(jsonb_agg(to_jsonb(i) ORDER BY i.created_at, i.investigation_id), '[]'::jsonb)
			 FROM investigation i WHERE i.org_id = $1 AND i.conversation_id = $2),
			'success_audits', (SELECT coalesce(jsonb_agg(to_jsonb(a) ORDER BY a.occurred_at, a.event_id), '[]'::jsonb)
			 FROM audit_event a WHERE a.org_id = $1
			 AND a.action IN ('conversation.opened', 'conversation.message-sent', 'investigation.opened'))
		)::text`, surfaceOrg, conversationID).Scan(&state)
		if err != nil {
			t.Fatal(err)
		}
		return state
	}
	before := snapshot()
	status, body = withoutAgent.call(t, http.MethodPost, restartedPath+"/messages", initial)
	var replayed struct{ ExecutionID string }
	decodeInto(t, body, &replayed)
	if status != http.StatusAccepted || replayed.ExecutionID == "" || replayed != admitted {
		t.Fatalf("replaying accepted Message without a model = %d: %s", status, body)
	}
	status, beforeRead := withoutAgent.call(t, http.MethodGet, restartedPath, nil)
	if status != http.StatusOK {
		t.Fatalf("reading retained work before refusal = %d: %s", status, beforeRead)
	}

	status, body = withoutAgent.call(t, http.MethodPost, restartedPath+"/messages",
		map[string]any{"clientMessageId": uuid.NewString(), "text": "must not be accepted"})
	if status != http.StatusServiceUnavailable ||
		!strings.Contains(body, "no model provider configured") {
		t.Fatalf("following up after Agent downgrade = %d: %s", status, body)
	}
	after := snapshot()
	status, afterRead := withoutAgent.call(t, http.MethodGet, restartedPath, nil)
	if status != http.StatusOK {
		t.Fatalf("reading retained work after refusal = %d: %s", status, afterRead)
	}
	if after != before || afterRead != beforeRead {
		t.Fatalf("refused follow-up changed retained work\nbefore database: %s\nafter database: %s\nbefore API: %s\nafter API: %s",
			before, after, beforeRead, afterRead)
	}
}
