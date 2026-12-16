package agent

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

func TestPostmortemDraftReportsModelContextOverflow(t *testing.T) {
	for _, test := range []struct {
		name      string
		window    int
		ollama    bool
		wantCalls int32
	}{
		{name: "ollama protects its configured window", window: 1, ollama: true},
		{name: "hosted provider decides despite estimated overflow", window: 1, wantCalls: 1},
		{name: "hosted provider rejects unknown window", wantCalls: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":400,"message":"This model's maximum context length is 1 token."}}`)
			}))
			defer server.Close()
			var chat model.ChatModel = newOpenRouterChatModel("fixture/unknown-context", "fixture", server.URL, server.Client())
			if test.ollama {
				native, err := model.NewOllamaNativeChatModel(model.OllamaNativeConfig{
					BaseURL: server.URL, Model: "fixture", HTTPClient: server.Client(), NumCtx: test.window,
				})
				if err != nil {
					t.Fatal(err)
				}
				chat = deploymentModel{ChatModel: native}
			} else if test.window != 0 {
				chat = contextSizedModel{ChatModel: chat, window: test.window}
			}
			_, err := PostmortemDraft(chat, "fixture")(t.Context(), postmortem.GenerationInput{Title: "Checkout unavailable"}, "On call")
			if !errors.Is(err, postmortem.ErrSnapshotTooLarge) || calls.Load() != test.wantCalls {
				t.Fatalf("got %v and %d provider calls, want snapshot-too-large and %d calls", err, calls.Load(), test.wantCalls)
			}
		})
	}
}

func TestPostmortemDraftCanDescribeAnIncidentWithAnUnresolvedCause(t *testing.T) {
	started := time.Date(2026, time.August, 27, 9, 0, 0, 0, time.UTC)
	resolved := started.Add(15 * time.Minute)
	incidentID := uuid.New()
	snapshot := newPostmortemSnapshot(postmortem.GenerationInput{
		IncidentID:  incidentID,
		Title:       "Checkout latency",
		FirstSeenAt: started,
		ResolvedAt:  resolved,
		Results: []postmortem.InvestigationResult{
			{
				InvestigationID: uuid.New(),
				Conclusion: investigation.Conclusion{
					Status:  investigation.Inconclusive,
					Summary: "The source of the latency remains unresolved.",
				},
			},
		},
	}, "On-call engineer")

	report := postmortemReport{
		ExecutiveSummary: "Checkout latency was reported. The cause remains unresolved.",
		Impact:           "The number of affected users is unknown.",
		Detection:        "Needs human input.",
		Timeline: []postmortemMilestoneRef{
			{MilestoneNumber: 2, Description: "Incident marked resolved."},
			{MilestoneNumber: 1, Description: "Incident first recorded."},
		},
		RootCauses:          []postmortemFindingRef{},
		ContributingFactors: []postmortemFindingRef{},
		Resolution:          "The recovery mechanism remains unknown.",
		WhatWentWell:        []string{},
		WhatWentWrong:       []string{},
		DetectionGaps:       []string{},
		ActionItems:         []postmortemAction{},
		OpenQuestions:       []string{"What caused the latency, and how was recovery verified?"},
	}
	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	draft, err := parsePostmortemReport(snapshot, raw)
	if err != nil {
		t.Fatal(err)
	}
	if draft.IncidentID != incidentID || draft.ExecutiveSummary != report.ExecutiveSummary ||
		len(draft.RootCauses) != 0 || len(draft.Timeline) != 2 ||
		!draft.Timeline[0].At.Equal(started) || !draft.Timeline[1].At.Equal(resolved) {
		t.Fatalf("the draft did not preserve the incident facts and unresolved cause: %+v", draft)
	}
}

func TestPostmortemFindingsUseAssessedEvidence(t *testing.T) {
	investigationID, runID := uuid.New(), uuid.New()
	ref := postmortemFindingRef{InvestigationID: investigationID.String(), FindingNumber: 1}
	snapshot := postmortemSnapshot{
		Conclusions: []postmortem.InvestigationResult{{
			InvestigationID: investigationID,
			Conclusion: investigation.Conclusion{
				Status: investigation.SupportedExplanation,
				Findings: []investigation.Finding{{
					Kind:         investigation.FindingCause,
					Statement:    "The connection pool was exhausted.",
					EvidenceRefs: []investigation.EvidenceRef{{ToolRunID: runID}},
				}},
			},
		}},
		Observations: []postmortemObservation{{
			InvestigationID: investigationID,
			ToolRunID:       runID,
			Outcome:         "succeeded",
		}},
	}
	statements, ok := resolvePostmortemFindings(snapshot, []postmortemFindingRef{ref}, investigation.FindingCause)
	if !ok || len(statements) != 1 || statements[0].Statement != "The connection pool was exhausted." ||
		len(statements[0].EvidenceRefs) != 1 || statements[0].EvidenceRefs[0].ToolRunID != runID {
		t.Fatalf("assessed cause was not preserved: %+v", statements)
	}
	for _, refs := range [][]postmortemFindingRef{
		{{InvestigationID: investigationID.String()}},
		{{InvestigationID: investigationID.String(), FindingNumber: 2}},
		{{InvestigationID: uuid.NewString(), FindingNumber: 1}},
		{ref, ref},
	} {
		if _, ok := resolvePostmortemFindings(snapshot, refs, investigation.FindingCause); ok {
			t.Fatalf("invalid finding selection was accepted: %+v", refs)
		}
	}
	if _, ok := resolvePostmortemFindings(snapshot, []postmortemFindingRef{ref}, investigation.FindingContributingFactor); ok {
		t.Fatal("a root cause was accepted as a contributing factor")
	}
	snapshot.Observations[0].Outcome = "failed"
	if _, ok := resolvePostmortemFindings(snapshot, []postmortemFindingRef{ref}, investigation.FindingCause); ok {
		t.Fatal("a failed read established a root cause")
	}
	snapshot.Observations[0].Outcome = "succeeded"
	snapshot.Conclusions[0].Conclusion.Status = investigation.Inconclusive
	if _, ok := resolvePostmortemFindings(snapshot, []postmortemFindingRef{ref}, investigation.FindingCause); ok {
		t.Fatal("an inconclusive report established a root cause")
	}
}

func TestPostmortemTimelineUsesRecordedProvenance(t *testing.T) {
	at := time.Now().UTC()
	id, runID := uuid.New(), uuid.New()
	snapshot := postmortemSnapshot{
		Timeline: []postmortem.TimelineEntry{
			{At: at, Description: "Incident first recorded"},
			{At: at.Add(time.Minute), InvestigationID: id.String(), Description: "Investigation concluded"},
		},
		Observations: []postmortemObservation{{
			InvestigationID: id,
			ToolRunID:       runID,
			Outcome:         "succeeded",
		}},
	}
	citation := investigation.EvidenceRef{ToolRunID: runID}
	refs := []postmortemMilestoneRef{
		{MilestoneNumber: 2, Description: "Investigation concluded.", EvidenceRefs: []investigation.EvidenceRef{citation}},
		{MilestoneNumber: 1, Description: "Incident first recorded."},
	}
	timeline, ok := resolvePostmortemTimeline(snapshot, refs)
	if !ok || len(timeline) != 2 || !timeline[0].At.Equal(at) ||
		timeline[0].InvestigationID != "" || timeline[1].InvestigationID != id.String() ||
		len(timeline[1].EvidenceRefs) != 1 || timeline[1].EvidenceRefs[0] != citation {
		t.Fatalf("incorrect timeline provenance: %+v", timeline)
	}
	for _, invalid := range [][]postmortemMilestoneRef{
		{{MilestoneNumber: 0, Description: "Unknown."}},
		{{MilestoneNumber: 3, Description: "Unknown."}},
		{refs[0], refs[0]},
		{{MilestoneNumber: 1, Description: "Incident first recorded.", EvidenceRefs: []investigation.EvidenceRef{citation}}},
	} {
		if _, ok := resolvePostmortemTimeline(snapshot, invalid); ok {
			t.Fatalf("invalid timeline selection accepted: %+v", invalid)
		}
	}
	snapshot.Observations[0].Outcome = "failed"
	if _, ok := resolvePostmortemTimeline(snapshot, refs); ok {
		t.Fatal("failed read accepted as timeline evidence")
	}
}
