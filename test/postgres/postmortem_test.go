package storage_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

type postmortemSnapshotStore struct {
	postmortem.Store
	afterRead func()
}

func (s postmortemSnapshotStore) GenerationInput(
	ctx context.Context, organization, incident uuid.UUID,
) (postmortem.GenerationInput, error) {
	input, err := s.Store.GenerationInput(ctx, organization, incident)
	if err == nil {
		s.afterRead()
	}
	return input, err
}

func TestPostmortemLifecycleIsIncidentOwnedAndTenantScoped(t *testing.T) {
	t.Parallel()

	database, organization := migratedDatabase(t)
	registration := enrolledRelay(t, database, organization)
	integration := kubernetesIntegration(t, database, organization, registration)
	incident := recordIncident(t, database, organization, integration, "postmortem-incident")

	if _, err := database.GenerationInput(context.Background(), organization,
		incident); !errors.Is(err, postmortem.ErrNotEligible) {
		t.Fatalf("open incident generation error = %v", err)
	}
	pool, err := poolForTest(database, organization)
	if err != nil {
		t.Fatal(err)
	}
	principal := ownerOf(t, organization)
	if _, err = pool.Exec(context.Background(), `INSERT INTO app_user(user_id, issuer, subject, email)
		VALUES ($1, 'test', $2, 'reviewer@example.test')`, principal.UserID(), principal.UserID().String()); err != nil {
		t.Fatal(err)
	}
	t.Run("non-finite resolution", func(t *testing.T) {
		if _, err := pool.Exec(t.Context(), `
			UPDATE incident SET status = 2, resolved_at = 'infinity'::timestamptz
			WHERE incident_id = $1 AND org_id = $2`, incident, organization); err != nil {
			t.Fatal(err)
		}
		if _, err := database.GenerationInput(t.Context(), organization, incident); err == nil {
			t.Fatal("Postmortem generation accepted a non-finite resolution timestamp")
		}
	})
	if _, err = pool.Exec(context.Background(), `
		UPDATE incident
		   SET status = 2, resolved_at = now(), updated_at = now()
		 WHERE incident_id = $1 AND org_id = $2`, incident, organization); err != nil {
		t.Fatal(err)
	}
	legacyRun, legacyReport := uuid.New(), uuid.New()
	if _, err = pool.Exec(t.Context(), `
		INSERT INTO investigation (org_id, investigation_id, incident_id, subject, window_from,
		    window_until, status, concluded_at, conclusion)
		VALUES ($1, $2, $3, 'legacy report', now()-interval '1 hour', now(), 2, now(),
		    '{"status":"supported_explanation","summary":"Checkout pooled too many connections.",
		      "findings":[{"kind":"cause","statement":"The pool exhausted connections.","runRefs":[1,1]}],
		      "hypotheses":[{"statement":"The connection pool exhausted connections.","status":"supported","runRefs":[1]}],
		      "limitations":[{"statement":"Further source detail was unavailable.","runRefs":[2]}],
		      "actions":[{"title":"Bound the connection pool","runRefs":[1]}]}'::jsonb);`,
		organization, legacyReport, incident); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(t.Context(), `
		INSERT INTO investigation_tool_run (org_id, tool_run_id, investigation_id, ordinal, tool,
		    window_from, window_until, outcome, started_at, finished_at)
		VALUES ($1, $2, $3, 1, 'read', now()-interval '1 hour', now(), 1, now(), now());`,
		organization, legacyRun, legacyReport); err != nil {
		t.Fatal(err)
	}
	nativeReport := uuid.New()
	base := time.Date(2026, 8, 27, 9, 0, 0, 0, time.UTC)
	if _, err := pool.Exec(t.Context(), `
		UPDATE investigation SET concluded_at = $3::timestamptz + interval '1 minute'
		WHERE org_id = $1 AND investigation_id = $2`,
		organization, legacyReport, base); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `
		WITH report AS (
		    INSERT INTO investigation (org_id, investigation_id, incident_id, subject, window_from,
		        window_until, status, concluded_at, error)
		    VALUES ($1, $2, $3, 'native report', $4::timestamptz - interval '1 hour', $4, 3, $4, 'execution failed')
		    RETURNING investigation_id
		)
		INSERT INTO agent_execution (org_id, execution_id, investigation_id, status, started_at)
		SELECT $1, gen_random_uuid(), investigation_id, 'failed', $4::timestamptz - interval '1 minute' FROM report`,
		organization, nativeReport, incident, base.Add(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(t.Context(), `
		WITH chat AS (
		    INSERT INTO conversation (org_id, conversation_id, incident_id, source, title)
		    VALUES ($1, gen_random_uuid(), $2, 'web', 'checkout discussion') RETURNING conversation_id
		)
		INSERT INTO conversation_message (org_id, conversation_id, sequence, role, author_id, author_name,
		    text, window_from, window_until)
		SELECT $1, conversation_id, message.sequence, message.role, message.author_id, message.author_name,
		    message.text, now()-interval '1 hour', now() FROM chat
		CROSS JOIN (VALUES (1, 1, $3::text, 'On call', 'I observed the rollback.'),
		    (2, 2, $3::text, 'Assistant', 'Generated recap.'),
		    (3, 1, '', '', 'Unattributed comment.')) message(sequence, role, author_id, author_name, text);`,
		organization, incident, principal.UserID().String()); err != nil {
		t.Fatal(err)
	}

	input, err := database.GenerationInput(context.Background(), organization, incident)
	if err != nil || input.IncidentID != incident || input.Title == "" || input.ResolvedAt.IsZero() {
		t.Fatalf("generation input = %+v err=%v", input, err)
	}
	if len(input.Results) != 1 || input.Results[0].InvestigationID != legacyReport {
		t.Fatalf("unexpected Postmortem conclusions: %+v", input.Results)
	}
	conclusion := input.Results[0].Conclusion
	want := []investigation.EvidenceRef{{ToolRunID: legacyRun}}
	if len(conclusion.Findings) != 1 || !slices.Equal(conclusion.Findings[0].EvidenceRefs, want) ||
		len(conclusion.Hypotheses) != 1 || !slices.Equal(conclusion.Hypotheses[0].EvidenceRefs, want) ||
		len(conclusion.Limitations) != 1 || !slices.Equal(conclusion.Limitations[0].EvidenceRefs, []investigation.EvidenceRef{{}}) {
		t.Fatalf("historical references did not resolve to canonical IDs and unavailable evidence: %+v", conclusion)
	}
	if len(input.InvestigationTimeline) != 3 {
		t.Fatalf("expected three recorded lifecycle entries: %+v", input.InvestigationTimeline)
	}
	for index, expected := range []struct {
		id          uuid.UUID
		description string
	}{
		{legacyReport, "Investigation concluded"},
		{nativeReport, "Investigation started"},
		{nativeReport, "Investigation failed"},
	} {
		entry := input.InvestigationTimeline[index]
		if entry.InvestigationID != expected.id.String() || entry.Description != expected.description ||
			!entry.At.Equal(base.Add(time.Duration(index+1)*time.Minute)) {
			t.Fatalf("timeline entry %d did not preserve the lifecycle facts: %+v", index, entry)
		}
	}
	historical, err := database.InvestigationExecutionSnapshot(t.Context(), organization, legacyReport)
	if err != nil || historical.ExecutionID != uuid.Nil || historical.Status != "completed" ||
		historical.InvestigationID != legacyReport ||
		len(historical.Tools) != 1 || historical.Tools[0].ToolRunID != legacyRun {
		t.Fatalf("the retained Investigation could not reconnect without an execution: %+v, %v", historical, err)
	}
	if len(input.Messages) != 1 || input.Messages[0].Author != "On call" ||
		input.Messages[0].Text != "I observed the rollback." {
		t.Fatalf("wrong testimony in Postmortem snapshot: %+v", input.Messages)
	}
	draft := postmortem.MarkHumanInput(postmortem.Postmortem{
		IncidentID: incident,
		Status:     postmortem.StatusDraft,
		Revision:   1,
		Title:      input.Title,
		RootCauses: []postmortem.CitedStatement{{
			InvestigationID: legacyReport.String(),
			Statement:       conclusion.Findings[0].Statement,
			EvidenceRefs:    conclusion.Findings[0].EvidenceRefs,
		}},
		ActionItems: []postmortem.ActionItem{{
			Title:           conclusion.Actions[0].Title,
			InvestigationID: legacyReport.String(),
			EvidenceRefs:    conclusion.Actions[0].EvidenceRefs,
		}},
	}, postmortem.HumanInput{})
	stubDraft := func(context.Context, postmortem.GenerationInput, string) (postmortem.Postmortem, error) {
		return draft, nil
	}
	created, err := database.CreateDraft(context.Background(), principal,
		organization, draft, nil)
	if err != nil || created.Revision != 1 || created.Status != postmortem.StatusDraft ||
		created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Fatalf("created = %+v err=%v", created, err)
	}

	draft.Revision = 2
	draft.Resolution = "Rolled back the deployment."
	replaced, err := database.ReplaceDraft(context.Background(), principal,
		organization, postmortem.StatusDraft, draft, nil)
	if err != nil || replaced.Revision != 2 || replaced.Resolution != draft.Resolution {
		t.Fatalf("replaced = %+v err=%v", replaced, err)
	}
	impact := "Checkout failed for a subset of users."
	actions := []postmortem.ActionItem{{
		Title: "Bound database pools", Owner: "Database team", Deadline: "2026-09-15",
		Verification: "Database utilization remains below the limit.",
	}}
	corrected, err := database.Correct(context.Background(), principal,
		organization, incident, postmortem.Corrections{Impact: &impact, ActionItems: &actions})
	if err != nil || corrected.Impact != impact || corrected.ActionItems[0].Owner != "Database team" {
		t.Fatalf("corrected = %+v err=%v", corrected, err)
	}
	t.Run("regeneration cannot overwrite a concurrent correction", func(t *testing.T) {
		const concurrentImpact = "Correction while a replacement draft is in progress."
		service := postmortem.Service{Draft: stubDraft, Store: postmortemSnapshotStore{
			Store: database,
			afterRead: func() {
				impact := concurrentImpact
				var err error
				corrected, err = database.Correct(t.Context(), principal, organization, incident,
					postmortem.Corrections{Impact: &impact})
				if err != nil {
					t.Fatal(err)
				}
			},
		}}
		_, err := service.Regenerate(t.Context(), principal, organization, incident, postmortem.HumanInput{})
		if !errors.Is(err, postmortem.ErrRevisionChanged) {
			t.Fatalf("stale regeneration returned %v", err)
		}
		saved, err := database.Postmortem(t.Context(), organization, incident)
		if err != nil || saved.Revision != corrected.Revision || saved.Impact != concurrentImpact {
			t.Fatalf("concurrent correction was lost: %+v, %v", saved, err)
		}
	})
	t.Run("deleted testimony cannot be republished", func(t *testing.T) {
		if len(input.Messages) == 0 || input.Messages[0].ConversationID == uuid.Nil {
			t.Fatal("expected an attributed web Conversation in the snapshot")
		}
		started := make(chan struct{})
		resume := make(chan struct{})
		service := postmortem.Service{
			Store: database,
			Draft: func(context.Context, postmortem.GenerationInput, string) (postmortem.Postmortem, error) {
				close(started)
				<-resume
				return draft, nil
			},
		}
		done := make(chan error, 1)
		go func() {
			_, err := service.Regenerate(
				context.Background(),
				principal,
				organization,
				incident,
				postmortem.HumanInput{},
			)
			done <- err
		}()
		select {
		case <-started:
		case err := <-done:
			t.Fatalf("generation stopped before the source-change test: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("regeneration did not reach the snapshot boundary")
		}
		if _, err := pool.Exec(t.Context(), `
			UPDATE conversation SET deleted_at = now()
			WHERE org_id = $1 AND conversation_id = $2`,
			organization, input.Messages[0].ConversationID); err != nil {
			close(resume)
			t.Fatal(err)
		}
		close(resume)
		if err := <-done; !errors.Is(err, postmortem.ErrSourceChanged) {
			t.Fatalf("regeneration with deleted testimony returned %v", err)
		}
	})

	ctx := t.Context()
	runID, reportID := uuid.New(), uuid.New()
	if _, err := pool.Exec(ctx, `
		WITH thread AS (
		    INSERT INTO conversation (org_id, conversation_id, source, title)
		    VALUES ($1, gen_random_uuid(), 'slack', 'private thread') RETURNING conversation_id
		), message AS (
		    INSERT INTO conversation_message (org_id, conversation_id, sequence, role, text, window_from, window_until)
		    SELECT $1, conversation_id, 1, 1, 'private question', now()-interval '1 hour', now() FROM thread
		    RETURNING conversation_id, sequence
		), execution AS (
		    INSERT INTO agent_execution (org_id, execution_id, conversation_id, message_sequence, status)
		    SELECT $1, gen_random_uuid(), conversation_id, sequence, 'completed' FROM message RETURNING execution_id
		)
		INSERT INTO investigation_tool_run (org_id, tool_run_id, execution_id, tool, window_from,
		    window_until, outcome, started_at, finished_at)
		SELECT $1, $2, execution_id, 'read', now()-interval '1 hour', now(), 1, now(), now() FROM execution`,
		organization, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO investigation (org_id, investigation_id, incident_id, subject, window_from,
		    window_until, status, concluded_at, conclusion)
		VALUES ($1, $2, $3, 'derived report', now()-interval '1 hour', now(), 2, now(),
		    jsonb_build_object('findings', jsonb_build_array(jsonb_build_object('evidenceRefs',
		        jsonb_build_array(jsonb_build_object('toolRunId', $4::uuid))))))`,
		organization, reportID, incident, runID); err != nil {
		t.Fatal(err)
	}

	timeline := []postmortem.TimelineEntry{{
		Description: "Unrecorded read", EvidenceRefs: []investigation.EvidenceRef{{ToolRunID: uuid.New()}},
	}}
	if _, err := database.Correct(ctx, principal, organization, incident, postmortem.Corrections{Timeline: &timeline}); !errors.Is(err, postmortem.ErrUnavailableEvidence) {
		t.Errorf("correction accepted a dangling timeline UUID: %v", err)
	}
	restricted := []postmortem.ActionItem{{
		Title: "Review private source", InvestigationID: reportID.String(),
	}}
	if _, err := database.Correct(ctx, principal, organization, incident, postmortem.Corrections{ActionItems: &restricted}); !errors.Is(err, postmortem.ErrUnavailableEvidence) {
		t.Errorf("correction accepted a restricted Investigation: %v", err)
	}
	service := postmortem.Service{Draft: stubDraft, Store: postmortemSnapshotStore{
		Store: database,
		afterRead: func() {
			if _, err := database.Review(ctx, principal, organization, incident); err != nil {
				t.Fatal(err)
			}
		},
	}}
	if _, err := service.Regenerate(ctx, principal, organization, incident,
		postmortem.HumanInput{}); !errors.Is(err, postmortem.ErrRevisionChanged) {
		t.Fatalf("regeneration concurrent with review returned %v", err)
	}
	reviewed, err := database.Postmortem(ctx, organization, incident)
	if err != nil || reviewed.Status != postmortem.StatusReviewed || reviewed.ReviewedAt.IsZero() ||
		reviewed.ReviewedByUserID == nil || *reviewed.ReviewedByUserID != principal.UserID() ||
		reviewed.Revision != corrected.Revision {
		t.Fatalf("reviewed = %+v err=%v", reviewed, err)
	}
	other := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	if _, err := database.Postmortem(ctx, other, incident); !errors.Is(err, postmortem.ErrUnknown) {
		t.Fatalf("other tenant read error = %v", err)
	}
	if reviewed.UpdatedAt.Before(created.CreatedAt.Add(-time.Second)) {
		t.Errorf("review timestamp moved backwards: created=%s reviewed=%s",
			created.CreatedAt, reviewed.UpdatedAt)
	}

	if _, err := pool.Exec(ctx, "DELETE FROM investigation_tool_run WHERE org_id = $1 AND tool_run_id = $2",
		organization, legacyRun); err != nil {
		t.Fatal(err)
	}
	draft.Revision = reviewed.Revision + 1
	if _, err := database.ReplaceDraft(ctx, principal, organization, postmortem.StatusReviewed, draft, nil); !errors.Is(err, postmortem.ErrDraftGeneration) {
		t.Fatalf("a draft referencing pruned evidence returned %v", err)
	}
	saved, err := database.Postmortem(ctx, organization, incident)
	if err != nil || saved.Revision != reviewed.Revision || saved.Status != postmortem.StatusReviewed {
		t.Fatalf("the reviewed report was lost after prune: %+v, %v", saved, err)
	}

	if _, err := pool.Exec(ctx, `
		UPDATE postmortem SET document = jsonb_set(document, '{rootCauses}',
		    jsonb_build_array(jsonb_build_object('evidenceRefs',
		        jsonb_build_array(jsonb_build_object('toolRunId', $3::uuid)))))
		WHERE org_id = $1 AND incident_id = $2`, organization, incident, runID); err != nil {
		t.Fatal(err)
	}
	input, err = database.GenerationInput(ctx, organization, incident)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range input.Results {
		if result.InvestigationID == reportID {
			t.Error("Postmortem generation could read a report citing a private Slack Chat Tool Run")
		}
	}
	if _, err := database.Postmortem(ctx, organization, incident); !errors.Is(err, postmortem.ErrUnknown) {
		t.Errorf("a retained Postmortem with private UUID evidence was readable: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		UPDATE postmortem SET document = jsonb_build_object(
		    'executiveSummary', 'summary retained from the derived report',
		    'timeline', jsonb_build_array(jsonb_build_object('investigationId', $3::uuid)))
		WHERE org_id = $1 AND incident_id = $2`, organization, incident, reportID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Postmortem(ctx, organization, incident); !errors.Is(err, postmortem.ErrUnknown) {
		t.Errorf("a Postmortem with a private derived summary was readable: %v", err)
	}
}
