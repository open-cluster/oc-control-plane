package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	aserr "github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/errors"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/auth/session"
	"github.com/open-cluster/oc-control-plane/internal/incident"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

func TestPostmortemGenerationRequiresModelButSavedDraftRemainsEditable(t *testing.T) {
	plane := startIncidents(t)
	started := time.Now().UTC().Add(-time.Hour)
	ended := started.Add(20 * time.Minute)
	key := `{}:{alertname="CheckoutUnavailable"}`
	if status := plane.deliver(t, grouped(key, "postmortem-fp", "CheckoutUnavailable", started)); status != http.StatusAccepted {
		t.Fatalf("firing delivery = %d", status)
	}
	if status := plane.deliver(t, groupedResolution(key, "postmortem-fp",
		"CheckoutUnavailable", started, ended)); status != http.StatusAccepted {
		t.Fatalf("resolution delivery = %d", status)
	}
	incidents := plane.incidents(t, "?status=resolved")
	if len(incidents.Items) != 1 || !incidents.Items[0].PostmortemEligible {
		t.Fatalf("resolved incidents = %+v", incidents.Items)
	}
	base := "/api/v1/incidents/" +
		incidents.Items[0].ID + "/postmortem"

	status, body := plane.call(t, http.MethodPost, base, nil)
	if status != http.StatusServiceUnavailable {
		t.Fatalf("generate without a model answered %d: %s", status, body)
	}
	if status, body = plane.call(t, http.MethodGet, base, nil); status != http.StatusNotFound {
		t.Fatalf("unavailable generation created a report: %d %s", status, body)
	}

	connection, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(t.Context()) }()
	if _, err := connection.Exec(t.Context(), `
		INSERT INTO postmortem (org_id, incident_id, status, revision, document, updated_at)
		SELECT org_id, incident_id, 'draft', 1,
		       '{"title":"Checkout review","impact":"Needs human input.","resolution":"Rollback recorded.","_manualFields":{}}'::jsonb, now()
		  FROM incident WHERE incident_id = $1`, incidents.Items[0].ID); err != nil {
		t.Fatal(err)
	}
	status, body = plane.call(t, http.MethodPost, base+"/regenerate",
		map[string]any{"resolution": "Do not replace this report."})
	if status != http.StatusServiceUnavailable {
		t.Fatalf("regenerate without a model answered %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, base, nil)
	var draft postmortem.Postmortem
	if err := json.Unmarshal([]byte(body), &draft); err != nil {
		t.Fatal(err)
	}
	if status != http.StatusOK || draft.Revision != 1 || draft.Resolution != "Rollback recorded." {
		t.Fatalf("saved draft = %d: %s", status, body)
	}

	status, body = plane.call(t, http.MethodPatch, base, map[string]any{
		"rootCauses": []map[string]any{{
			"statement": "Pool exhaustion", "runRefs": []int{},
			"evidenceRefs": []map[string]any{{"investigationId": uuid.New(), "toolRunOrdinal": 1}},
		}},
	})
	if status != http.StatusBadRequest {
		t.Fatalf("correction with unavailable evidence answered %d: %s", status, body)
	}

	status, body = plane.call(t, http.MethodPatch, base,
		map[string]any{"impact": "A subset of checkout requests failed."})
	if status != http.StatusOK {
		t.Fatalf("correct answered %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodPost, base+"/review", nil)
	if status != http.StatusOK {
		t.Fatalf("review answered %d: %s", status, body)
	}
	var receipt map[string]json.RawMessage
	decodeInto(t, body, &receipt)
	if len(receipt) != 4 || receipt["executiveSummary"] != nil {
		t.Fatalf("review returned report content: %s", body)
	}
	status, body = plane.call(t, http.MethodGet, base, nil)
	if status != http.StatusOK {
		t.Fatalf("read reviewed report = %d: %s", status, body)
	}
	if err := json.Unmarshal([]byte(body), &draft); err != nil {
		t.Fatal(err)
	}
	if draft.Status != postmortem.StatusReviewed || draft.ReviewedAt.IsZero() ||
		draft.ReviewedByUserID == nil || *draft.ReviewedByUserID == uuid.Nil ||
		draft.Impact != "A subset of checkout requests failed." {
		t.Fatalf("reviewed draft = %+v", draft)
	}
}

type postmortemModel struct {
	bufferedModel
	requests chan []*message.Msg
	results  chan string
	failures chan error
}

func (postmortemModel) ContextSize() int { return 128_000 }

func (postmortemModel) CountTokens(prompt []*message.Msg, tools []model.ToolSchema) int {
	return (&model.OpenAIChatModel{}).CountTokens(prompt, tools)
}

func (m postmortemModel) Chat(
	ctx context.Context, prompt []*message.Msg, options ...model.CallOption,
) (*model.ChatResponse, error) {
	if !reportRequested(options) {
		return nil, errors.New("unexpected model request")
	}
	m.requests <- prompt
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case err := <-m.failures:
		return nil, err
	case result := <-m.results:
		if result == "" {
			return nil, errors.New("controlled provider failure")
		}
		return toolResponse("postmortem", "generate_structured_output", result), nil
	}
}

func TestNativePostmortemDraftUsesAuthorizedSnapshot(t *testing.T) {
	agent := postmortemModel{
		requests: make(chan []*message.Msg, 16),
		results:  make(chan string, 4),
		failures: make(chan error, 3),
	}
	plane, _ := agentPlane(t, agent)
	created := plane.createAlertmanager(t, "Alertmanager for native draft")
	name, fingerprint := "CheckoutUnavailable", "native-postmortem"
	key := `{}:{alertname="CheckoutUnavailable"}`
	started := time.Now().UTC().Add(-time.Hour)
	for _, payload := range []string{
		grouped(key, fingerprint, name, started),
		groupedResolution(key, fingerprint, name, started, started.Add(20*time.Minute)),
	} {
		if status, body := plane.deliver(t, created.Integration.ID, created.WebhookSecret,
			[]byte(payload)); status != http.StatusAccepted {
			t.Fatalf("delivery = %d: %s", status, body)
		}
	}
	incidentID := plane.incidentByTitle(t, name)
	connection, err := pgx.Connect(t.Context(), plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = connection.Close(t.Context()) }()
	seeded, err := connection.Exec(t.Context(), `
		WITH sources AS (
		    INSERT INTO conversation (org_id, conversation_id, incident_id, source, title)
		    SELECT $1, gen_random_uuid(), $2, source, source
		      FROM (VALUES ('web'), ('slack')) allowed(source)
		    RETURNING org_id, conversation_id, source
		), private_investigation AS (
		    INSERT INTO investigation (org_id, investigation_id, conversation_id, subject, window_from, window_until)
		    SELECT org_id, gen_random_uuid(), conversation_id, 'Private Investigation', now()-interval '1 hour', now()
		      FROM sources WHERE source = 'slack'
		    RETURNING investigation_id
		)
		INSERT INTO conversation_message (org_id, conversation_id, sequence, role, author_id, author_name,
		    text, window_from, window_until, investigation_id)
		SELECT org_id, conversation_id, 1, 1, 'author', 'On call',
		       CASE source WHEN 'web' THEN 'Observed the rollback.' ELSE 'Private Slack testimony.' END,
		       now()-interval '1 hour', now(), NULL::uuid FROM sources
		UNION ALL
		SELECT org_id, conversation_id, 2, 1, 'author', 'On call',
		       'Web testimony linked to a private Investigation.', now()-interval '1 hour', now(), investigation_id
		  FROM sources CROSS JOIN private_investigation WHERE source = 'web'`, surfaceOrg, incidentID)
	if err != nil || seeded.RowsAffected() != 3 {
		t.Fatalf("seeding Web and Slack testimony: %d rows, %v", seeded.RowsAffected(), err)
	}
	if _, err := connection.Exec(t.Context(), `
		INSERT INTO conversation_message (org_id, conversation_id, sequence, role, author_id, author_name,
		    text, window_from, window_until)
		SELECT c.org_id, c.conversation_id, sample.sequence, 1, 'author', 'On call',
		       format('Public update %s. ', sample.sequence) ||
		       repeat('Checked checkout latency against the database acquisition window. ', 48),
		       now()-interval '1 hour', now()
		FROM conversation c CROSS JOIN generate_series(3, 18) sample(sequence)
		WHERE c.org_id = $1 AND c.incident_id = $2 AND c.source = 'web'`, surfaceOrg, incidentID); err != nil {
		t.Fatal(err)
	}
	assessment, successfulRead, failedRead := uuid.New(), uuid.New(), uuid.New()
	if _, err := connection.Exec(t.Context(), `
		INSERT INTO investigation (org_id, investigation_id, incident_id, subject, window_from,
		    window_until, status, concluded_at, conclusion)
		VALUES ($1, $3, $2, 'Checkout unavailable', now()-interval '1 hour', now(), 2, now(),
		    jsonb_build_object('status', 'supported_explanation', 'summary', 'Checkout exhausted its connections.',
		        'findings', jsonb_build_array(jsonb_build_object('kind', 'cause', 'statement', 'The pool exhausted its connections.',
		            'evidenceRefs', jsonb_build_array(jsonb_build_object('toolRunId', $4::uuid))))))`,
		surfaceOrg, incidentID, assessment, successfulRead); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.Exec(t.Context(), `
		INSERT INTO investigation_tool_run (org_id, investigation_id, tool_run_id, ordinal, tool,
		    purpose, window_from, window_until, outcome, error, started_at, finished_at)
		VALUES ($1, $2, $3, 1, 'read', 'Checked the pool', now()-interval '1 hour', now(), 1, '', now(), now()),
		       ($1, $2, $4, 2, 'read', 'Checked retries', now()-interval '1 hour', now(), 2, 'read failed', now(), now())`,
		surfaceOrg, assessment, successfulRead, failedRead); err != nil {
		t.Fatal(err)
	}
	url := plane.base(surfaceOrg) + "/incidents/" + incidentID + "/postmortem"
	var firstSeenAt time.Time
	if err := connection.QueryRow(t.Context(), `
		SELECT first_seen_at FROM incident
		WHERE org_id = $1 AND incident_id = $2`, surfaceOrg, incidentID).Scan(&firstSeenAt); err != nil {
		t.Fatal(err)
	}
	report := func(summary string, citation uuid.UUID, milestone int) string {
		t.Helper()
		result, err := json.Marshal(map[string]any{
			"executiveSummary": summary,
			"impact":           "Customer impact has not been quantified.",
			"detection":        "CheckoutUnavailable alert.",
			"timeline": []map[string]any{{
				"milestoneNumber": milestone,
				"description":     "Checkout incident first recorded.",
				"evidenceRefs":    []any{},
			}},
			"rootCauses": []map[string]any{{
				"investigationId": assessment,
				"findingNumber":   1,
			}},
			"contributingFactors": []any{},
			"resolution":          "The on-call operator reported a rollback.",
			"whatWentWell":        []string{"The checkout alert recorded the degradation."},
			"whatWentWrong":       []string{"Connection pool exhaustion prevented checkout from obtaining connections."},
			"detectionGaps":       []string{"The supplied records do not establish the time of initial customer impact."},
			"actionItems": []map[string]any{{
				"title":           "Bound checkout database connection pools.",
				"verification":    "Verify that checkout load stays within the database connection budget.",
				"investigationId": assessment,
				"evidenceRefs":    []map[string]any{{"toolRunId": citation}},
			}},
			"openQuestions": []string{
				"Did retry traffic delay recovery?",
				strings.Repeat("Check connection lifetime. ", 130),
				strings.Repeat("Compare checkout retry patterns. ", 105),
				strings.Repeat("Confirm the timeline with the operator. ", 90),
				strings.Repeat("Review pool acquisition telemetry. ", 100),
				strings.Repeat("Verify regional checkout availability. ", 90),
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(result)
	}
	firstDraft := report("Checkout ran out of database connections.", successfulRead, 1)
	if len(firstDraft) <= 16*1024 {
		t.Fatal("fixture must exceed the old aggregate Postmortem limit")
	}

	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url,
		strings.NewReader(`{"resolution":"Rolled back the deployment."}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", uuid.NewString())
	request.Header.Set("Origin", "http://"+plane.api)
	request.AddCookie(&http.Cookie{Name: session.CookieName, Value: plane.sessionCookie})
	client := &http.Client{Timeout: 50 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("the generation admission did not return: %v", err)
	}
	document, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	status, body := response.StatusCode, string(document)
	if status != http.StatusAccepted {
		t.Fatalf("generation admission = %d: %s", status, body)
	}
	retry := request.Clone(t.Context())
	retry.Body, err = request.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	duplicate, err := client.Do(retry)
	if err != nil {
		t.Fatal(err)
	}
	duplicateBody, err := io.ReadAll(duplicate.Body)
	_ = duplicate.Body.Close()
	var first, second postmortem.Generation
	decodeInto(t, body, &first)
	decodeInto(t, string(duplicateBody), &second)
	if err != nil || duplicate.StatusCode != http.StatusAccepted || first.OperationID != second.OperationID {
		t.Fatalf("idempotent generation retry = %d: %s, %v", duplicate.StatusCode, duplicateBody, err)
	}
	if code, _ := plane.call(t, http.MethodGet, url, nil); code != http.StatusNotFound {
		t.Fatalf("draft became visible before the model returned: %d", code)
	}
	agent.results <- firstDraft
	awaitPostmortemGeneration(t, plane, url, body, "completed")
	status, body = plane.call(t, http.MethodGet, url, nil)
	if status != http.StatusOK || !strings.Contains(body, "Did retry traffic delay recovery?") {
		t.Fatalf("native draft = %d: %s", status, body)
	}
	var draft postmortem.Postmortem
	decodeInto(t, body, &draft)
	if draft.ExecutiveSummary != "Checkout ran out of database connections." ||
		draft.Impact != "Customer impact has not been quantified." ||
		draft.Resolution != "Rolled back the deployment." ||
		len(draft.RootCauses) != 1 || len(draft.RootCauses[0].EvidenceRefs) != 1 ||
		draft.RootCauses[0].EvidenceRefs[0].ToolRunID != successfulRead ||
		len(draft.ActionItems) != 1 || draft.ActionItems[0].Owner != postmortem.NeedsHumanInput ||
		draft.ActionItems[0].Deadline != postmortem.NeedsHumanInput ||
		len(draft.WhatWentWell) != 1 || len(draft.WhatWentWrong) != 1 ||
		len(draft.DetectionGaps) != 1 || len(draft.Timeline) != 1 ||
		!draft.Timeline[0].At.Equal(firstSeenAt) {
		t.Fatalf("native draft lost report sections, human input, or approved evidence: %+v", draft)
	}
	select {
	case captured := <-agent.requests:
		if len(captured) != 2 || captured[1].GetTextContent("") == nil {
			t.Fatalf("expected one prepared snapshot, got %d messages", len(captured))
		}
		snapshot := *captured[1].GetTextContent("")
		if len(snapshot) <= 32*1024 || !strings.Contains(snapshot, "Public update 18.") {
			t.Fatalf("provider did not receive the complete large source snapshot (%d bytes)", len(snapshot))
		}
		t.Logf("qualified %d snapshot bytes at %d prompt tokens in a %d-token model window",
			len(snapshot), agent.CountTokens(captured, nil), agent.ContextSize())
		for _, fact := range []string{incidentID, name, "On call", "Observed the rollback.", "Rolled back the deployment.",
			assessment.String(), successfulRead.String()} {
			if !strings.Contains(snapshot, fact) {
				t.Errorf("snapshot omitted %q", fact)
			}
		}
		if strings.Contains(snapshot, "Private Slack testimony.") ||
			strings.Contains(snapshot, "Web testimony linked to a private Investigation.") {
			t.Error("native draft exposed testimony from a restricted source")
		}
	default:
		t.Fatal("the configured native model was not used")
	}
	const correctedImpact = "Only checkout in Europe failed for seven minutes."
	if status, body = plane.call(t, http.MethodPatch, url, map[string]string{"impact": correctedImpact}); status != http.StatusOK {
		t.Fatalf("correct impact = %d: %s", status, body)
	}
	decodeInto(t, body, &draft)
	correctedRevision := draft.Revision
	agent.failures <- aserr.ErrModelRateLimited
	status, body = plane.call(t, http.MethodPost, url+"/regenerate", nil)
	if status != http.StatusAccepted {
		t.Fatalf("regeneration admission = %d: %s", status, body)
	}
	var regeneration postmortem.Generation
	decodeInto(t, body, &regeneration)
	for attempt := 1; attempt <= 2; attempt++ {
		select {
		case captured := <-agent.requests:
			snapshot := *captured[1].GetTextContent("")
			for _, value := range []string{correctedImpact, "Rolled back the deployment."} {
				if !strings.Contains(snapshot, value) {
					t.Errorf("regeneration attempt %d omitted operator input %q", attempt, value)
				}
			}
		case <-time.After(8 * time.Second):
			t.Fatalf("regeneration attempt %d did not reach the model", attempt)
		}
	}
	agent.results <- report("Seven minutes of checkout failures in Europe.", successfulRead, 1)
	awaitPostmortemGeneration(t, plane, url, body, "completed")
	var completedAttempt int
	if err := connection.QueryRow(t.Context(), `SELECT j.attempt
		FROM postmortem_generation g JOIN river_job j ON j.id = g.job_id
		WHERE g.org_id = $1 AND g.incident_id = $2 AND g.operation_id = $3 AND j.state = 'completed'`,
		surfaceOrg, incidentID, regeneration.OperationID).Scan(&completedAttempt); err != nil || completedAttempt != 2 {
		t.Fatalf("regeneration completed at River attempt %d, want 2: %v", completedAttempt, err)
	}
	status, body = plane.call(t, http.MethodGet, url, nil)
	decodeInto(t, body, &draft)
	if status != http.StatusOK || draft.Revision != correctedRevision+1 ||
		draft.Impact != correctedImpact || draft.Resolution != "Rolled back the deployment." {
		t.Fatalf("regenerate = %d: %s", status, body)
	}
	status, pending := plane.call(t, http.MethodPost, url+"/regenerate", nil)
	if status != http.StatusAccepted {
		t.Fatalf("admit generation before concurrent review = %d: %s", status, pending)
	}
	select {
	case <-agent.requests:
	case <-time.After(8 * time.Second):
		t.Fatal("regeneration did not start before review")
	}
	if status, body = plane.call(t, http.MethodPost, url+"/review", nil); status != http.StatusOK {
		t.Fatalf("review = %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, url, nil)
	if status != http.StatusOK {
		t.Fatalf("read reviewed report = %d: %s", status, body)
	}
	var reviewed postmortem.Postmortem
	decodeInto(t, body, &reviewed)
	agent.results <- report("A stale generation completed after review.", successfulRead, 1)
	awaitPostmortemGeneration(t, plane, url, pending, "failed")
	status, pending = plane.call(t, http.MethodPost, url+"/regenerate", nil)
	if status != http.StatusAccepted {
		t.Fatalf("admit generation before Incident reopening = %d: %s", status, pending)
	}
	select {
	case <-agent.requests:
	case <-time.After(8 * time.Second):
		t.Fatal("regeneration did not start before Incident reopening")
	}
	if _, err := connection.Exec(t.Context(), "UPDATE incident SET status = $3, resolved_at = NULL WHERE org_id = $1 AND incident_id = $2", surfaceOrg, incidentID, int16(incident.StatusOpen)); err != nil {
		t.Fatal(err)
	}
	agent.results <- report("An Incident reopened during inference.", successfulRead, 1)
	awaitPostmortemGeneration(t, plane, url, pending, "failed")
	if _, err := connection.Exec(t.Context(), "UPDATE incident SET status = $3, resolved_at = $4 WHERE org_id = $1 AND incident_id = $2", surfaceOrg, incidentID, int16(incident.StatusResolved), started.Add(20*time.Minute)); err != nil {
		t.Fatal(err)
	}
	for _, result := range []string{
		"",
		report("", successfulRead, 1),
		report("Unverified finding.", failedRead, 1),
		report("Unverified finding.", uuid.New(), 1),
		strings.Replace(report("Invalid finding selection.", successfulRead, 1),
			`"findingNumber":1`, `"findingNumber":2`, 1),
		strings.Replace(report("Invented mechanism.", successfulRead, 1),
			`"findingNumber":1`, `"findingNumber":1,"statement":"A DNS failure stopped checkout."`, 1),
		report("Invalid milestone.", successfulRead, 1000),
		strings.Replace(report("Invented provenance.", successfulRead, 1),
			`"milestoneNumber":1`, `"milestoneNumber":1,"investigationId":"invented"`, 1),
	} {
		agent.results <- result
		if status, body = plane.call(t, http.MethodPost, url+"/regenerate", nil); status != http.StatusAccepted {
			t.Fatalf("invalid generation admission: %d: %s", status, body)
		}
		awaitPostmortemGeneration(t, plane, url, body, "failed")
	}
	for range 3 {
		agent.failures <- aserr.ErrModelRateLimited
	}
	status, pending = plane.call(t, http.MethodPost, url+"/regenerate", map[string]string{"impact": "Discarded input"})
	if status != http.StatusAccepted {
		t.Fatalf("admit generation before retry exhaustion = %d: %s", status, pending)
	}
	var exhausted postmortem.Generation
	decodeInto(t, pending, &exhausted)
	settle := time.Now().Add(25 * time.Second)
	for {
		var state string
		var attempt, maxAttempts int
		if err := connection.QueryRow(t.Context(), `SELECT j.state, j.attempt, j.max_attempts
			FROM postmortem_generation g JOIN river_job j ON j.id = g.job_id
			WHERE g.org_id = $1 AND g.incident_id = $2 AND g.operation_id = $3`,
			surfaceOrg, incidentID, exhausted.OperationID).Scan(&state, &attempt, &maxAttempts); err != nil {
			t.Fatal(err)
		}
		if state == "discarded" && attempt == maxAttempts && attempt == 3 {
			break
		}
		if time.Now().After(settle) {
			t.Fatalf("River operation did not exhaust its retry budget: %s attempt %d/%d", state, attempt, maxAttempts)
		}
		if state == "retryable" {
			if _, err := connection.Exec(t.Context(), `UPDATE river_job j SET scheduled_at = now()
				FROM postmortem_generation g WHERE g.job_id = j.id AND j.state = 'retryable'
				AND g.org_id = $1 AND g.incident_id = $2 AND g.operation_id = $3`,
				surfaceOrg, incidentID, exhausted.OperationID); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := connection.Exec(t.Context(), `INSERT INTO river_job (kind, args, max_attempts)
		VALUES ('postmortem_input_retention', '{}', 1)`); err != nil {
		t.Fatal(err)
	}
	awaitPostmortemGeneration(t, plane, url, pending, "failed")
	settle = time.Now().Add(10 * time.Second)
	for {
		var scrubbed bool
		if err := connection.QueryRow(t.Context(), `SELECT outcome = 'failed' AND human_input = '{}'::jsonb
			FROM postmortem_generation WHERE org_id = $1 AND incident_id = $2 AND operation_id = $3`,
			surfaceOrg, incidentID, exhausted.OperationID).Scan(&scrubbed); err != nil {
			t.Fatal(err)
		}
		if scrubbed {
			break
		}
		if time.Now().After(settle) {
			t.Fatal("exhausted generation retained private input")
		}
		time.Sleep(50 * time.Millisecond)
	}
	requests := len(agent.requests)
	status, body = plane.call(t, http.MethodPost, url+"/regenerate", map[string]string{
		"resolution": strings.Repeat("x", 33*1024),
	})
	if status != http.StatusUnprocessableEntity || len(agent.requests) != requests {
		t.Fatalf("oversized snapshot reached the provider: %d: %s", status, body)
	}
	status, body = plane.call(t, http.MethodGet, url, nil)
	var saved postmortem.Postmortem
	decodeInto(t, body, &saved)
	if status != http.StatusOK || saved.Status != postmortem.StatusReviewed ||
		saved.Revision != reviewed.Revision || !saved.ReviewedAt.Equal(reviewed.ReviewedAt) ||
		saved.Resolution != reviewed.Resolution || !strings.Contains(body, "Did retry traffic delay recovery?") {
		t.Fatalf("failed regenerations changed the reviewed Postmortem: %d: %s", status, body)
	}
}

func awaitPostmortemGeneration(t *testing.T, plane *integrationPlane, path, admission, want string) {
	t.Helper()
	var accepted struct{ OperationID uuid.UUID }
	decodeInto(t, admission, &accepted)
	if accepted.OperationID == uuid.Nil {
		t.Fatalf("admission did not return an operation ID: %s", admission)
	}
	end := time.Now().Add(15 * time.Second)
	for {
		status, body := plane.call(t, http.MethodGet, path+"/operations/"+accepted.OperationID.String(), nil)
		if status != http.StatusOK {
			t.Fatalf("read generation operation = %d: %s", status, body)
		}
		var operation struct{ Status string }
		decodeInto(t, body, &operation)
		switch operation.Status {
		case "completed", "failed":
			if operation.Status != want {
				t.Fatalf("operation ended with %s, want %s: %s", operation.Status, want, body)
			}
			return
		}
		if time.Now().After(end) {
			t.Fatalf("operation did not reach %s: %s", want, body)
		}
		time.Sleep(40 * time.Millisecond)
	}
}

func TestPostmortemCorrectionSchema(t *testing.T) {
	schema := serializedSchema(t, "PostmortemCorrections")
	if err := schema.Validate(map[string]any{"title": "Checkout outage"}); err != nil {
		t.Fatal(err)
	}
	if schema.Validate(map[string]any{"unexpected": "value"}) == nil {
		t.Fatal("correction schema accepted an unknown field")
	}
}
