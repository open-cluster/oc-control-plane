package controlplane

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
)

func TestEvidenceReferenceSchemaRequiresCompleteOrdinalPair(t *testing.T) {
	t.Parallel()

	schema := serializedSchema(t, "EvidenceRef")
	runID, investigationID := uuid.NewString(), uuid.NewString()
	for _, ref := range []map[string]any{
		{"toolRunId": runID},
		{"investigationId": investigationID, "toolRunOrdinal": 1},
		{"toolRunId": runID, "investigationId": investigationID, "toolRunOrdinal": 1},
	} {
		if err := schema.Validate(ref); err != nil {
			t.Errorf("schema rejected a supported reference %v: %v", ref, err)
		}
	}
	for _, ref := range []map[string]any{
		{"toolRunId": runID, "investigationId": investigationID},
		{"toolRunId": runID, "toolRunOrdinal": 1},
	} {
		if err := schema.Validate(ref); err == nil {
			t.Errorf("schema accepted an incomplete ordinal pair: %v", ref)
		}
	}
}

func TestEvidenceReferencesResolveDistinctRunsAndSurvivePruning(t *testing.T) {
	plane := startIntegrationPlane(t)
	ctx := context.Background()
	database, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = database.Close(ctx) }()
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	refs := []investigation.HistoricalEvidenceRef{{InvestigationID: ids[0], ToolRunOrdinal: 1}, {InvestigationID: ids[1], ToolRunOrdinal: 1}}
	for index, id := range ids {
		conclusion := map[string]any{"status": "answer_only", "summary": "Prior observations."}
		switch index {
		case 1:
			conclusion["findings"] = []map[string]any{{
				"statement": "An observation in this Investigation.", "kind": "observation", "runRefs": []int{1},
			}}
		case 2:
			conclusion["findings"] = []map[string]any{{
				"statement": "Two prior observations.", "kind": "observation", "evidenceRefs": refs,
			}}
		}
		encoded, err := json.Marshal(conclusion)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = database.Exec(ctx, `INSERT INTO investigation
			(investigation_id, org_id, subject, window_from, window_until, status, concluded_at, conclusion)
			VALUES ($1,$2,'citation fixture',now()-interval '1 hour',now(),2,now(),$3)`, id, surfaceOrg, encoded); err != nil {
			t.Fatal(err)
		}
		if index < 2 {
			if _, err = database.Exec(ctx, `INSERT INTO investigation_tool_run
				(investigation_id,org_id,ordinal,tool,arguments,window_from,window_until,outcome,summary,started_at,finished_at)
				VALUES ($1,$2,1,'read','{"namespace":"shop"}'::jsonb,now()-interval '1 hour',now(),1,$3,
				'2026-10-28T10:00:00.123456Z','2026-10-28T10:00:00.123789Z')`, id, surfaceOrg, id.String()); err != nil {
				t.Fatal(err)
			}
		}
	}
	var runIDs []uuid.UUID
	for _, ref := range refs {
		status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+ref.InvestigationID.String(), nil)
		var source struct {
			Findings []struct {
				RunRefs      []int
				EvidenceRefs []investigation.EvidenceRef
			}
			Runs []struct {
				ID                    uuid.UUID
				Ordinal               int
				Summary               string
				Arguments             map[string]any
				StartedAt, FinishedAt string
				DurationMs            float64
			}
		}
		decodeInto(t, body, &source)
		if status != http.StatusOK || len(source.Runs) != 1 || source.Runs[0].ID == uuid.Nil || source.Runs[0].Ordinal != 1 ||
			source.Runs[0].Summary != ref.InvestigationID.String() ||
			source.Runs[0].Arguments["namespace"] != "shop" {
			t.Fatalf("citation resolved to the wrong run: %d %s", status, body)
		}
		runIDs = append(runIDs, source.Runs[0].ID)
		if ref.InvestigationID == ids[1] &&
			(len(source.Findings) != 1 || !slices.Equal(source.Findings[0].RunRefs, []int{1}) ||
				!slices.Equal(source.Findings[0].EvidenceRefs, []investigation.EvidenceRef{{ToolRunID: source.Runs[0].ID}})) {
			t.Errorf("retained local citation did not expose its UUID alongside the ordinal: %s", body)
		}
		if source.Runs[0].StartedAt != "2026-10-28T10:00:00.123456Z" ||
			source.Runs[0].FinishedAt != "2026-10-28T10:00:00.123789Z" || source.Runs[0].DurationMs != 0.333 {
			t.Fatalf("Tool execution precision or fractional duration was lost: %s", body)
		}
		var contract struct {
			Runs []map[string]json.RawMessage
		}
		decodeInto(t, body, &contract)
		if _, present := contract.Runs[0]["hypothesisId"]; present {
			t.Fatalf("Investigation detail still exposes hypothesisId: %s", body)
		}
		legacyPath := plane.base(surfaceOrg) + "/investigations/" + ref.InvestigationID.String() + "/runs/1/observation"
		if status, body := plane.call(t, http.MethodGet, legacyPath, nil); status != http.StatusNotFound {
			t.Errorf("retired ordinal endpoint returned %d: %s", status, body)
		}
		observationPath := plane.base(surfaceOrg) + "/tool-runs/" + source.Runs[0].ID.String() + "/observation"
		code, retained := plane.call(t, http.MethodGet, observationPath, nil)
		var observation struct {
			ID              uuid.UUID
			ObservationText *string
			WindowApplied   *bool
		}
		decodeInto(t, retained, &observation)
		if code != http.StatusOK || observation.ID != source.Runs[0].ID ||
			observation.ObservationText != nil || observation.WindowApplied != nil {
			t.Fatalf("legacy absence was represented as observed data or applied bounds: %d %s", code, retained)
		}
		if _, err := database.Exec(ctx, `UPDATE investigation_tool_run SET observation_text='' WHERE org_id=$1 AND investigation_id=$2 AND ordinal=1`, surfaceOrg, ref.InvestigationID); err != nil {
			t.Fatal(err)
		}
		code, retained = plane.call(t, http.MethodGet, observationPath, nil)
		decodeInto(t, retained, &observation)
		if code != http.StatusOK || observation.ObservationText == nil || *observation.ObservationText != "" {
			t.Fatal("a retained empty observation was confused with legacy absence")
		}
		const limit = investigation.MaxToolObservationBytes
		maximum := strings.Repeat("界", limit/len("界")) + strings.Repeat("a", limit%len("界"))
		if _, err := database.Exec(ctx, `UPDATE investigation_tool_run SET observation_text=$3 WHERE org_id=$1 AND investigation_id=$2 AND ordinal=1`, surfaceOrg, ref.InvestigationID, maximum); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(ctx, `UPDATE investigation_tool_run SET observation_text=$3 WHERE org_id=$1 AND investigation_id=$2 AND ordinal=1`, surfaceOrg, ref.InvestigationID, maximum+"a"); err == nil {
			t.Fatal("database accepted an observation beyond the UTF-8 byte ceiling")
		}
		code, retained = plane.call(t, http.MethodGet, observationPath, nil)
		decodeInto(t, retained, &observation)
		if code != http.StatusOK || observation.ObservationText == nil || *observation.ObservationText != maximum {
			t.Fatal("maximum bounded text did not round trip")
		}
		code, ordinary := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+ref.InvestigationID.String(), nil)
		if code != http.StatusOK || len(ordinary) > 4096 || strings.Contains(ordinary, "observationText") {
			t.Fatal("retained text increased ordinary detail payload size")
		}
		restore := plane.switchOrganization(t, neighbourOrg)
		status, body = plane.call(t, http.MethodGet, plane.base(neighbourOrg)+"/investigations/"+ref.InvestigationID.String(), nil)
		restore()
		if status != http.StatusNotFound {
			t.Fatalf("cross-Organization citation disclosed data: %d %s", status, body)
		}
	}
	if runIDs[0] == runIDs[1] {
		t.Fatal("two Investigations' first runs shared an evidence identity")
	}
	foreignInvestigation, foreignRun := uuid.New(), uuid.New()
	if _, err := database.Exec(ctx, `
		WITH source AS (
			INSERT INTO investigation
				(org_id, investigation_id, subject, window_from, window_until, status, concluded_at)
			VALUES ($1, $2, 'unrelated Investigation', now()-interval '1 hour', now(), 2, now())
			RETURNING org_id, investigation_id
		)
		INSERT INTO investigation_tool_run
			(org_id, investigation_id, tool_run_id, ordinal, tool, window_from, window_until, outcome, started_at, finished_at)
		SELECT org_id, investigation_id, $3, 1, 'read', now()-interval '1 hour', now(), 1, now(), now() FROM source`,
		neighbourOrg, foreignInvestigation, foreignRun); err != nil {
		t.Fatal(err)
	}
	rejectedRefs := []investigation.HistoricalEvidenceRef{
		{InvestigationID: foreignInvestigation, ToolRunOrdinal: 1},
		{InvestigationID: ids[1], ToolRunOrdinal: 1, ToolRunID: runIDs[0]},
	}
	rejected, err := json.Marshal(rejectedRefs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `UPDATE investigation
		SET conclusion = jsonb_set(conclusion, '{findings,0,evidenceRefs}', $3::jsonb)
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, ids[2], rejected); err != nil {
		t.Fatal(err)
	}
	status, detail := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+ids[2].String(), nil)
	var rejectedDetail struct {
		Findings []struct {
			EvidenceRefs []investigation.HistoricalEvidenceRef
		}
		EvidenceUnavailable bool
	}
	decodeInto(t, detail, &rejectedDetail)
	if status != http.StatusOK || !rejectedDetail.EvidenceUnavailable || len(rejectedDetail.Findings) != 1 ||
		!slices.Equal(rejectedDetail.Findings[0].EvidenceRefs, rejectedRefs) {
		t.Fatalf("resolved foreign or mismatched evidence: %d %s", status, detail)
	}

	refs[0] = investigation.HistoricalEvidenceRef{ToolRunID: runIDs[0]}
	refs = append(refs,
		investigation.HistoricalEvidenceRef{InvestigationID: ids[0], ToolRunOrdinal: 1},
		investigation.HistoricalEvidenceRef{InvestigationID: ids[0], ToolRunOrdinal: 1, ToolRunID: runIDs[0]},
	)
	encodedRefs, err := json.Marshal(refs)
	if err != nil {
		t.Fatal(err)
	}
	historicalLimitation := investigation.Limitation{Type: "missing_access", Statement: "Service logs were inaccessible."}
	encodedLimitations, err := json.Marshal([]investigation.Limitation{historicalLimitation})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `UPDATE investigation
		SET conclusion = jsonb_set(conclusion, '{findings,0,evidenceRefs}', $3::jsonb)
		  || jsonb_build_object('limitations', $4::jsonb)
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, ids[2], encodedRefs, encodedLimitations); err != nil {
		t.Fatal(err)
	}
	for _, prune := range []bool{false, true} {
		if prune {
			if _, err = database.Exec(ctx, `DELETE FROM investigation_tool_run WHERE org_id=$1 AND investigation_id=$2`, surfaceOrg, ids[0]); err != nil {
				t.Fatal(err)
			}
		}
		status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/investigations/"+ids[2].String(), nil)
		var result struct {
			Findings []struct {
				EvidenceRefs []investigation.HistoricalEvidenceRef
			}
			EvidenceUnavailable bool
			Limitations         []investigation.Limitation
		}
		decodeInto(t, body, &result)
		expected := append(slices.Clone(refs), investigation.HistoricalEvidenceRef{ToolRunID: runIDs[1]})
		if status != http.StatusOK || len(result.Findings) != 1 || !slices.Equal(result.Findings[0].EvidenceRefs, expected) {
			t.Errorf("retained paired citation lost its address or did not expose its UUID: %d %s", status, body)
		}
		if result.EvidenceUnavailable != prune || len(result.Limitations) != 1 ||
			result.Limitations[0].Type != historicalLimitation.Type || result.Limitations[0].Statement != historicalLimitation.Statement {
			t.Fatalf("wrong evidence availability: %s", body)
		}
	}
	var unchanged bool
	if err := database.QueryRow(ctx, `SELECT conclusion #> '{findings,0,evidenceRefs}' = $3::jsonb
		FROM investigation WHERE org_id = $1 AND investigation_id = $2`,
		surfaceOrg, ids[2], encodedRefs).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("reading canonical evidence changed the retained citations: %v", err)
	}

	privateChat := uuid.New()
	if _, err := database.Exec(ctx, `INSERT INTO conversation (org_id, conversation_id, source, title)
		VALUES ($1, $2, 'slack', 'private conversation')`, surfaceOrg, privateChat); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "/messages"} {
		path := plane.base(surfaceOrg) + "/conversations/" + privateChat.String() + suffix
		if status, body := plane.call(t, http.MethodGet, path, nil); status != http.StatusNotFound {
			t.Fatalf("web Conversation endpoint exposed Slack content: %d %s", status, body)
		}
	}
	if status, body := plane.call(t, http.MethodGet, plane.base(surfaceOrg)+"/conversations", nil); status != http.StatusOK || strings.Contains(body, privateChat.String()) {
		t.Fatalf("web Conversation listing exposed a Slack thread: %d %s", status, body)
	}
	if _, err := database.Exec(ctx, `UPDATE investigation SET conversation_id = $3
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, ids[1], privateChat); err != nil {
		t.Fatal(err)
	}
	privateInvestigation := plane.base(surfaceOrg) + "/investigations/" + ids[1].String()
	if status, body := plane.call(t, http.MethodGet, privateInvestigation, nil); status != http.StatusNotFound {
		t.Fatalf("a web read found private Slack evidence: %d %s", status, body)
	}
	privateObservation := plane.base(surfaceOrg) + "/tool-runs/" + runIDs[1].String() + "/observation"
	if status, body := plane.call(t, http.MethodGet, privateObservation, nil); status != http.StatusNotFound {
		t.Fatalf("the Tool Run UUID exposed a private Slack observation: %d %s", status, body)
	}
	derived := plane.base(surfaceOrg) + "/investigations/" + ids[2].String()
	if status, body := plane.call(t, http.MethodGet, derived, nil); status != http.StatusNotFound {
		t.Fatalf("a retained web report exposed a restricted Slack citation: %d %s", status, body)
	}
	refs[1] = investigation.HistoricalEvidenceRef{ToolRunID: runIDs[1]}
	encodedRefs, err = json.Marshal(refs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `UPDATE investigation
		SET conclusion = jsonb_set(conclusion, '{findings,0,evidenceRefs}', $3::jsonb)
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, ids[2], encodedRefs); err != nil {
		t.Fatal(err)
	}
	if status, body := plane.call(t, http.MethodGet, derived, nil); status != http.StatusNotFound {
		t.Fatalf("a UUID-only Slack citation exposed its web report: %d %s", status, body)
	}
	webChat, current := uuid.New(), uuid.New()
	if _, err := database.Exec(ctx, `INSERT INTO conversation (org_id, conversation_id, source, title)
		VALUES ($1, $2, 'web', 'web conversation')`, surfaceOrg, webChat); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `UPDATE investigation SET conversation_id = $3
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, ids[2], webChat); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `INSERT INTO investigation
		(investigation_id, org_id, subject, window_from, window_until, conversation_id)
		VALUES ($1, $2, 'independent Investigation', now()-interval '1 hour', now(), $3)`, current, surfaceOrg, webChat); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(ctx, `INSERT INTO conversation_message
		(org_id, conversation_id, sequence, role, text, investigation_id, window_from, window_until)
		VALUES ($1, $2, 1, 2, 'prior restricted summary', $3, now()-interval '1 hour', now()),
		       ($1, $2, 2, 1, 'prior restricted question', $3, now()-interval '1 hour', now()),
		       ($1, $2, 3, 1, 'ordinary Web question', NULL, now()-interval '1 hour', now()),
		       ($1, $2, 4, 2, 'public historical summary', $4, now()-interval '1 hour', now())`,
		surfaceOrg, webChat, ids[2], current); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "/messages"} {
		path := plane.base(surfaceOrg) + "/conversations/" + webChat.String() + suffix
		status, body := plane.call(t, http.MethodGet, path, nil)
		if status != http.StatusOK || strings.Contains(body, "prior restricted summary") ||
			strings.Contains(body, "prior restricted question") || strings.Contains(body, ids[2].String()) {
			t.Errorf("web Conversation projection exposed restricted history or failed: %d %s", status, body)
		}
		if suffix == "/messages" {
			if !strings.Contains(body, "ordinary Web question") || !strings.Contains(body, "public historical summary") {
				t.Errorf("web Conversation lost authorized Messages: %d %s", status, body)
			}
			if strings.Contains(body, `"investigationId"`) || strings.Contains(body, current.String()) {
				t.Errorf("web Messages exposed the retired Investigation ownership field: %d %s", status, body)
			}
		}
	}

	stream := openEventStream(t, plane, current.String())
	defer func() { _ = stream.Body.Close() }()
	reader := bufio.NewReader(stream.Body)
	if first, err := reader.ReadString('\n'); err != nil || first != "event: snapshot\n" {
		t.Fatalf("the open stream did not emit a snapshot: %q, %v", first, err)
	}
	if _, err := database.Exec(ctx, `
		UPDATE investigation SET status = 2, concluded_at = now(),
		    conclusion = jsonb_build_object('findings', jsonb_build_array(jsonb_build_object('evidenceRefs',
		        jsonb_build_array(jsonb_build_object('toolRunId', $3::uuid)))))
		WHERE org_id = $1 AND investigation_id = $2`, surfaceOrg, current, runIDs[1]); err != nil {
		t.Fatal(err)
	}
	events, err := io.ReadAll(reader)
	if err != nil || strings.Contains(string(events), `"status":"completed"`) {
		t.Fatalf("an open web stream exposed a restricted terminal state: %q, %v", events, err)
	}
}

func TestChatToolRunObservationRequiresAnAuthorizedWebOwner(t *testing.T) {
	plane := startIntegrationPlane(t)
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, plane.dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	const observation = "Retained Tool result"
	seed := func(source string) (conversationID, executionID, runID uuid.UUID) {
		t.Helper()
		conversationID, executionID, runID = uuid.New(), uuid.New(), uuid.New()
		if _, err := conn.Exec(ctx, `INSERT INTO conversation (org_id, conversation_id, source, title)
			VALUES ($1, $2, $3, 'Evidence access')`, surfaceOrg, conversationID, source); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO conversation_message (org_id, conversation_id, sequence, role, text, window_from, window_until)
			VALUES ($1, $2, 1, 1, 'Read health metrics', now()-interval '1 hour', now()),
			       ($1, $2, 2, 2, 'Health metrics observed', now()-interval '1 hour', now())`, surfaceOrg, conversationID); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO agent_execution
			(org_id, execution_id, conversation_id, message_sequence, reply_message_sequence, status, started_at)
			VALUES ($1, $2, $3, 1, 2, 'completed', now())`, surfaceOrg, executionID, conversationID); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO investigation_tool_run
			(org_id, execution_id, tool_run_id, tool, window_from, window_until, outcome, started_at, finished_at, observation_text)
			VALUES ($1, $2, $3, 'prometheus_query', now()-interval '1 hour', now(), 1, now(), now(), $4)`,
			surfaceOrg, executionID, runID, observation); err != nil {
			t.Fatal(err)
		}
		return conversationID, executionID, runID
	}
	conversationID, executionID, runID := seed("web")
	_, _, privateRun := seed("slack")
	base := plane.base(surfaceOrg) + "/tool-runs/"
	path := base + runID.String() + "/observation"
	status, body := plane.call(t, http.MethodGet, path, nil)
	if status != http.StatusOK {
		t.Fatalf("web Chat observation = %d: %s", status, body)
	}
	var result map[string]any
	decodeInto(t, body, &result)
	if result["id"] != runID.String() || result["conversationId"] != conversationID.String() ||
		result["executionId"] != executionID.String() || result["observationText"] != observation {
		t.Fatalf("wrong observation owner or content: %s", body)
	}
	if err := serializedSchema(t, "ToolRunObservation").Validate(result); err != nil {
		t.Fatalf("Chat observation violates OpenAPI: %v", err)
	}
	if status, _ := plane.call(t, http.MethodGet, base+privateRun.String()+"/observation", nil); status != http.StatusNotFound {
		t.Fatalf("Slack observation = %d", status)
	}
	restore := plane.switchOrganization(t, neighbourOrg)
	status, _ = plane.call(t, http.MethodGet, path, nil)
	restore()
	if status != http.StatusNotFound {
		t.Fatalf("foreign Chat observation = %d", status)
	}

	if _, err := conn.Exec(ctx, `UPDATE organization_membership SET role='viewer' WHERE org_id=$1`, surfaceOrg); err != nil {
		t.Fatal(err)
	}
	if status, _ := plane.call(t, http.MethodGet, path, nil); status != http.StatusForbidden {
		t.Fatalf("Viewer observation = %d", status)
	}
	snapshot := plane.base(surfaceOrg) + "/conversations/" + conversationID.String() + "/executions/" + executionID.String()
	if status, body := plane.call(t, http.MethodGet, snapshot, nil); status != http.StatusOK ||
		!strings.Contains(body, runID.String()) || strings.Contains(body, observation) {
		t.Fatalf("Viewer's Tool Run metadata = %d: %s", status, body)
	}
	if _, err := conn.Exec(ctx, `UPDATE organization_membership SET role='editor' WHERE org_id=$1`, surfaceOrg); err != nil {
		t.Fatal(err)
	}
	if status, _ := plane.call(t, http.MethodGet, path, nil); status != http.StatusOK {
		t.Fatalf("Editor observation = %d", status)
	}
	if _, err := conn.Exec(ctx, `UPDATE conversation SET deleted_at=now() WHERE org_id=$1 AND conversation_id=$2`, surfaceOrg, conversationID); err != nil {
		t.Fatal(err)
	}
	if status, _ := plane.call(t, http.MethodGet, path, nil); status != http.StatusNotFound {
		t.Fatalf("deleted Chat observation = %d", status)
	}
}
