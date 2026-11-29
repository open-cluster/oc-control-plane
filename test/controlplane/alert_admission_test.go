package controlplane

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/open-cluster/oc-control-plane/internal/app"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres"

	"github.com/open-cluster/oc-control-plane/internal/config"
	"github.com/open-cluster/oc-control-plane/internal/webhooks"
)

func TestAlertAdmissionWithoutAgentKeepsIncidentIntakeAvailable(t *testing.T) {
	plane := startAlertAdmissionIntakeWithOptions(t, 1, app.Options{})
	if status := plane.deliver(t, intakeSecret,
		string(alertmanagerPayload("no-agent", "no-agent"))); status != http.StatusAccepted {
		t.Fatalf("delivery without an Agent=%d", status)
	}

	ctx := context.Background()
	connection, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()

	var alerts, incidents, conversations, investigations int
	if err = connection.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM alert_event WHERE org_id = $1),
		       (SELECT count(*) FROM incident WHERE org_id = $1),
		       (SELECT count(*) FROM conversation WHERE org_id = $1),
		       (SELECT count(*) FROM investigation WHERE org_id = $1)`,
		intakeOrganization).Scan(&alerts, &incidents, &conversations, &investigations); err != nil {
		t.Fatal(err)
	}
	if alerts != 1 || incidents != 1 || conversations != 0 || investigations != 0 {
		t.Fatalf("without Agent: Alert Events=%d Incidents=%d Conversations=%d Investigations=%d",
			alerts, incidents, conversations, investigations)
	}
}

func TestAcceptedAlertWithoutAgentIsNotBackfilledAfterRestart(t *testing.T) {
	plane := startAlertAdmissionIntakeWithOptions(t, 1, app.Options{})
	body := string(alertmanagerPayload("no-backfill", "no-backfill"))
	if status := plane.deliver(t, intakeSecret, body); status != http.StatusAccepted {
		t.Fatalf("first delivery without Agent=%d", status)
	}
	plane.shutdown()

	restarted := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = plane.dsn
		cfg.MaxPendingInvestigations = 1
	}, app.Options{Model: &blockingModel{}})
	replay := &intakePlane{
		controlPlane: restarted,
		address:      listeningAddress(t, restarted, ""),
		integration:  plane.integration,
		dsn:          plane.dsn,
	}
	if status := replay.deliver(t, intakeSecret, body); status != http.StatusOK {
		t.Fatalf("accepted duplicate after Agent became available=%d", status)
	}

	ctx := context.Background()
	connection, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(ctx) }()
	var investigations int
	if err = connection.QueryRow(ctx,
		`SELECT count(*) FROM investigation WHERE org_id = $1`,
		intakeOrganization).Scan(&investigations); err != nil {
		t.Fatal(err)
	}
	if investigations != 0 {
		t.Fatalf("accepted no-Agent delivery was backfilled into %d Investigations", investigations)
	}
}

func TestAlertPendingCapacityReturnsRetryableServiceUnavailable(t *testing.T) {
	plane := startAlertAdmissionIntake(t, 1)
	first := string(alertmanagerPayload("first", "first"))
	if status := plane.deliver(t, intakeSecret, first); status != http.StatusAccepted {
		t.Fatalf("first delivery=%d", status)
	}
	status, headers, body := deliverAlertAdmission(t, plane,
		string(alertmanagerPayload("second", "second")))
	if status != http.StatusServiceUnavailable || headers.Get("Retry-After") == "" {
		t.Fatalf("capacity refusal=%d Retry-After=%q: %s", status, headers.Get("Retry-After"), body)
	}
	if status := plane.deliver(t, intakeSecret, first); status != http.StatusOK {
		t.Fatalf("exact accepted duplicate at full capacity=%d", status)
	}
	if events := plane.alertEvents(t); len(events) != 1 {
		t.Fatalf("refused delivery retained %d Alert Events, want one from first delivery", len(events))
	}
}

func TestOversizedAlertBatchReturnsPermanentBadRequest(t *testing.T) {
	plane := startAlertAdmissionIntake(t, 1)
	body := `{"alerts":[
		{"status":"firing","fingerprint":"one","labels":{"alertname":"untrusted-one"},"startsAt":"2026-09-29T10:00:00Z"},
		{"status":"firing","fingerprint":"two","labels":{"alertname":"untrusted-two"},"startsAt":"2026-09-29T10:00:00Z"}]}`
	status, headers, response := deliverAlertAdmission(t, plane, body)
	if status != http.StatusBadRequest || headers.Get("Retry-After") != "" || strings.Contains(response, "untrusted-") {
		t.Fatalf("permanent refusal=%d Retry-After=%q: %s", status, headers.Get("Retry-After"), response)
	}
	if events := plane.alertEvents(t); len(events) != 0 {
		t.Fatalf("oversized delivery left %d Alert Events", len(events))
	}
}

func TestAlertAdmissionEmitsDistinctOperationalSignals(t *testing.T) {
	plane := startAlertAdmissionIntake(t, 1)
	acceptedBody := string(alertmanagerPayload("accepted", "accepted"))
	if status := plane.deliver(t, intakeSecret, acceptedBody); status != http.StatusAccepted {
		t.Fatalf("accepted delivery=%d", status)
	}
	if status := plane.deliver(t, intakeSecret, acceptedBody); status != http.StatusOK {
		t.Fatalf("duplicate delivery=%d", status)
	}
	if status := plane.deliver(t, intakeSecret,
		string(alertmanagerPayload("capacity", "capacity"))); status != http.StatusServiceUnavailable {
		t.Fatalf("capacity refusal=%d", status)
	}
	oversized := `{"alerts":[
		{"status":"firing","fingerprint":"one","labels":{"alertname":"one"},"startsAt":"2026-09-29T10:00:00Z"},
		{"status":"firing","fingerprint":"two","labels":{"alertname":"two"},"startsAt":"2026-09-29T10:00:00Z"}]}`
	if status := plane.deliver(t, intakeSecret, oversized); status != http.StatusBadRequest {
		t.Fatalf("permanent batch refusal=%d", status)
	}

	status, metrics := plane.get(t, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("GET /metrics = %d: %s", status, metrics)
	}
	hasMetric := func(name, value string, labels ...string) bool {
		for line := range strings.Lines(metrics) {
			if !strings.HasPrefix(line, name) ||
				!strings.HasSuffix(strings.TrimSpace(line), " "+value) {
				continue
			}
			matched := true
			for _, label := range labels {
				matched = matched && strings.Contains(line, label)
			}
			if matched {
				return true
			}
		}
		return false
	}
	for _, signal := range []struct {
		name   string
		value  string
		labels []string
	}{
		{"oc_webhooks_requests_total", "1", []string{`surface="alert"`, `result="accepted"`}},
		{"oc_webhooks_requests_total", "1", []string{`surface="alert"`, `result="duplicate"`}},
		{"oc_webhooks_requests_total", "1", []string{`surface="alert"`, `result="rate_limited"`}},
		{"oc_webhooks_requests_total", "1", []string{`surface="alert"`, `result="rejected"`}},
		{"oc_webhooks_alert_events_total", "1", nil},
	} {
		if !hasMetric(signal.name, signal.value, signal.labels...) {
			t.Errorf("metrics do not expose %s=%s with %v:\n%s",
				signal.name, signal.value, signal.labels, metrics)
		}
	}
}

func TestAlertAdmissionCorrelatesAcceptedAndRefusedRequests(t *testing.T) {
	plane := startAlertAdmissionIntake(t, 2)
	tests := []struct {
		body   string
		status int
	}{
		{string(alertmanagerPayload("correlated", "correlated")), http.StatusAccepted},
		{"{", http.StatusBadRequest},
	}
	for _, test := range tests {
		status, headers, body := deliverAlertAdmission(t, plane, test.body)
		if status != test.status {
			t.Fatalf("delivery status=%d, want %d: %s", status, test.status, body)
		}
		requestID := headers.Get("X-Request-Id")
		if len(requestID) != 32 {
			t.Fatalf("delivery request ID=%q", requestID)
		}
		var matched bool
		for _, entry := range plane.logs.logLines(t) {
			if entry["msg"] != "Request served" || entry["request_id"] != requestID {
				continue
			}
			matched = true
			if entry["status"] != float64(test.status) {
				t.Errorf("request %s logged status=%v", requestID, entry["status"])
			}
			if traceID, ok := entry["trace_id"].(string); !ok || strings.Trim(traceID, "0") == "" {
				t.Errorf("request %s logged trace_id=%v", requestID, entry["trace_id"])
			}
		}
		if !matched {
			t.Errorf("no request log matched response request ID %q", requestID)
		}
	}
}

func TestAcceptedAlertInvestigationRemainsClaimableAfterApplicationRestart(t *testing.T) {
	plane := startAlertAdmissionIntake(t, 1)
	if status := plane.deliver(t, intakeSecret, string(alertmanagerPayload("restart", "restart"))); status != http.StatusAccepted {
		t.Fatalf("delivery before restart=%d", status)
	}
	plane.shutdown()
	startControlPlane(t, func(cfg *config.Config) {
		cfg.DatabaseDSN = plane.dsn
		cfg.MaxPendingInvestigations = 1
	})
	database, err := storage.OpenDatabase(context.Background(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	org, claimed, err := database.ClaimNextAgentExecution(context.Background(), time.Minute)
	if err != nil || org.String() != intakeOrganization {
		t.Fatalf("claim after restart: org=%s err=%v", org, err)
	}
	if claimed.InvestigationID == uuid.Nil || claimed.ConversationID != uuid.Nil {
		t.Fatalf("automatic execution owner: %+v", claimed)
	}
	if _, err := database.Investigation(context.Background(), org, claimed.InvestigationID); err != nil {
		t.Fatalf("reading Investigation after restart: %v", err)
	}
	connection, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(context.Background()) }()
	var work int
	if err := connection.QueryRow(t.Context(), `SELECT count(*) FROM slack_message_work WHERE org_id = $1`, org).
		Scan(&work); err != nil || work != 0 {
		t.Fatalf("alert still depended on webhook work: rows=%d err=%v", work, err)
	}
}

func startAlertAdmissionIntake(t *testing.T, maximum int) *intakePlane {
	t.Helper()
	agent := &blockingModel{started: make(chan uuid.UUID, 1)}
	plane := startAlertAdmissionIntakeWithOptions(t, maximum, app.Options{Model: agent})

	ctx := context.Background()
	connection, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = connection.Exec(ctx, `
		WITH opened AS (
			INSERT INTO investigation (investigation_id, org_id, subject, window_from, window_until, requested_by)
			SELECT gen_random_uuid(), org_id, 'capacity worker blocker', now() - interval '1 minute', now(), user_id
			FROM organization_membership WHERE org_id = $1 AND role = 'admin' LIMIT 1
			RETURNING org_id, investigation_id
		)
		INSERT INTO agent_execution (org_id, execution_id, investigation_id)
		SELECT org_id, gen_random_uuid(), investigation_id FROM opened`, intakeOrganization); err != nil {
		_ = connection.Close(ctx)
		t.Fatal(err)
	}
	_ = connection.Close(ctx)

	select {
	case <-agent.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the capacity test Agent was not claimed")
	}
	return plane
}

func startAlertAdmissionIntakeWithOptions(
	t *testing.T, maximum int, options app.Options,
) *intakePlane {
	t.Helper()
	var dsn string
	plane := startControlPlaneRunning(t, func(cfg *config.Config) {
		cfg.MaxPendingInvestigations = maximum
		if options.Model != nil {
			cfg.InvestigationWorkers = 1
		}
		dsn = cfg.DatabaseDSN
	}, options)
	return &intakePlane{controlPlane: plane, address: listeningAddress(t, plane, ""),
		integration: configureIntegration(t, dsn, intakeOrganization, intakeSecret), dsn: dsn}
}

func deliverAlertAdmission(t *testing.T, plane *intakePlane, body string) (int, http.Header, string) {
	t.Helper()
	request, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		fmt.Sprintf("http://%s/webhooks/v1/integrations/%s/alert-events", plane.address, plane.integration),
		strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set(webhooks.TokenHeader, intakeSecret)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, response.Header, string(content)
}
