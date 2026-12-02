package ai

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

//go:embed postmortem.schema.json
var postmortemDraftSchema json.RawMessage

const (
	maxPostmortemPromptBytes = 32 * 1024
	maxPostmortemOutputBytes = 16 * 1024
)

type postmortemSnapshot struct {
	IncidentID     uuid.UUID
	Title          string
	FirstSeenAt    time.Time
	ResolvedAt     time.Time
	Alerts         []postmortem.AlertEvent
	Timeline       []postmortem.TimelineEntry
	Conclusions    []postmortem.InvestigationResult
	Observations   []postmortemObservation
	Testimony      []postmortem.Message
	HumanInput     postmortem.HumanInput
	HumanInputFrom string
}

type postmortemObservation struct {
	InvestigationID uuid.UUID
	ToolRunID       uuid.UUID
	Purpose         string
	Summary         string
	Outcome         string
	StartedAt       time.Time
	FinishedAt      time.Time
}

type postmortemReport struct {
	ExecutiveSummary    string                      `json:"executiveSummary"`
	Impact              string                      `json:"impact"`
	Detection           string                      `json:"detection"`
	Timeline            []postmortem.TimelineEntry   `json:"timeline"`
	RootCauses          []postmortem.CitedStatement  `json:"rootCauses"`
	ContributingFactors []postmortem.CitedStatement  `json:"contributingFactors"`
	Resolution          string                      `json:"resolution"`
	WhatWentWell        []string                    `json:"whatWentWell"`
	WhatWentWrong       []string                    `json:"whatWentWrong"`
	DetectionGaps       []string                    `json:"detectionGaps"`
	ActionItems         []postmortemAction          `json:"actionItems"`
	OpenQuestions       []string                    `json:"openQuestions"`
}

type postmortemAction struct {
	Title           string                      `json:"title"`
	Verification    string                      `json:"verification"`
	InvestigationID string                      `json:"investigationId"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs"`
}

// PostmortemDraft drafts an incident review using the configured model.
// The application owns publication, review state, and evidence validation.
func PostmortemDraft(chat model.ChatModel, modelSecret string) postmortem.DraftGenerator {
	if chat == nil {
		return nil
	}
	secrets := modelSecretForms(modelSecret)
	return func(ctx context.Context, input postmortem.GenerationInput, author string) (postmortem.Postmortem, error) {
		snapshot := newPostmortemSnapshot(input, author)
		encoded, err := json.Marshal(snapshot)
		if err != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		if len(encoded) > maxPostmortemPromptBytes {
			return postmortem.Postmortem{}, postmortem.ErrSnapshotTooLarge
		}
		safe := redactModelSecret(string(encoded), secrets)
		if len(safe) > maxPostmortemPromptBytes || json.Unmarshal([]byte(safe), &snapshot) != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		prompt := []*message.Msg{
			message.NewMsg("system", message.RoleSystem, PostmortemInstructions),
			message.NewMsg("operator", message.RoleUser, safe),
		}
		response, err := model.GenerateStructuredOutput(ctx, chat, prompt, postmortemDraftSchema)
		if err != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		if len(response) > maxPostmortemOutputBytes {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		return parsePostmortemReport(snapshot, []byte(redactModelSecret(string(response), secrets)))
	}
}

func newPostmortemSnapshot(input postmortem.GenerationInput, author string) postmortemSnapshot {
	snapshot := postmortemSnapshot{
		IncidentID:     input.IncidentID,
		Title:          input.Title,
		FirstSeenAt:    input.FirstSeenAt,
		ResolvedAt:     input.ResolvedAt,
		Alerts:         input.AlertEvents,
		Timeline:       input.InvestigationTimeline,
		Conclusions:    input.Results,
		Testimony:      input.Messages,
		HumanInput:     input.Human,
		HumanInputFrom: author,
	}
	for _, evidence := range input.Runs {
		run := evidence.Run
		outcome := "failed"
		if run.Outcome == investigation.RunSucceeded {
			outcome = "succeeded"
		}
		snapshot.Observations = append(snapshot.Observations, postmortemObservation{
			InvestigationID: evidence.InvestigationID,
			ToolRunID:       run.ID,
			Purpose:         run.Purpose,
			Summary:         run.Summary,
			Outcome:         outcome,
			StartedAt:       run.StartedAt,
			FinishedAt:      run.FinishedAt,
		})
	}
	return snapshot
}

func parsePostmortemReport(snapshot postmortemSnapshot, raw []byte) (postmortem.Postmortem, error) {
	var report postmortemReport
	if len(raw) > maxPostmortemOutputBytes || !json.Valid(raw) {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	for _, text := range []string{report.ExecutiveSummary, report.Impact, report.Detection, report.Resolution} {
		if !validPostmortemText(text) {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
	}
	for _, section := range [][]string{report.WhatWentWell, report.WhatWentWrong, report.DetectionGaps, report.OpenQuestions} {
		if section == nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		for _, text := range section {
			if !validPostmortemText(text) {
				return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
			}
		}
	}
	if report.Timeline == nil || report.RootCauses == nil || report.ContributingFactors == nil || report.ActionItems == nil {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}

	for _, entry := range report.Timeline {
		if !validPostmortemText(entry.Description) || !knownPostmortemEvent(snapshot, entry) {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
	}
	slices.SortStableFunc(report.Timeline, func(a, b postmortem.TimelineEntry) int {
		return a.At.Compare(b.At)
	})
	for _, statement := range report.RootCauses {
		if !validCausalStatement(snapshot, statement, investigation.FindingCause) {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
	}
	for _, statement := range report.ContributingFactors {
		if !validCausalStatement(snapshot, statement, investigation.FindingContributingFactor) {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
	}

	draft := postmortem.Postmortem{
		IncidentID:          snapshot.IncidentID,
		Status:              postmortem.StatusDraft,
		Revision:            1,
		Title:               snapshot.Title,
		ExecutiveSummary:    report.ExecutiveSummary,
		Impact:              report.Impact,
		Detection:           report.Detection,
		Timeline:            report.Timeline,
		RootCauses:          report.RootCauses,
		ContributingFactors: report.ContributingFactors,
		Resolution:          report.Resolution,
		WhatWentWell:        report.WhatWentWell,
		WhatWentWrong:       report.WhatWentWrong,
		DetectionGaps:       report.DetectionGaps,
		ActionItems:         make([]postmortem.ActionItem, 0, len(report.ActionItems)),
		OpenQuestions:       report.OpenQuestions,
	}
	for _, action := range report.ActionItems {
		if !validPostmortemText(action.Title) || !validPostmortemText(action.Verification) ||
			!successfulPostmortemRefs(snapshot, action.EvidenceRefs) ||
			!knownPostmortemInvestigation(snapshot, action.InvestigationID) {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		draft.ActionItems = append(draft.ActionItems, postmortem.ActionItem{
			Title:           action.Title,
			Owner:           postmortem.NeedsHumanInput,
			Deadline:        postmortem.NeedsHumanInput,
			Verification:    action.Verification,
			InvestigationID: action.InvestigationID,
			EvidenceRefs:    action.EvidenceRefs,
		})
	}
	return draft, nil
}

func validPostmortemText(text string) bool {
	return strings.TrimSpace(text) != "" && len(text) <= 4096
}

// Causal statements may paraphrase a retained Finding, but cannot invent
// a new evidence set or promote a contributing factor into a root cause.
func validCausalStatement(snapshot postmortemSnapshot, statement postmortem.CitedStatement, kind investigation.FindingKind) bool {
	if !validPostmortemText(statement.Statement) || len(statement.EvidenceRefs) == 0 ||
		!successfulPostmortemRefs(snapshot, statement.EvidenceRefs) {
		return false
	}
	for _, result := range snapshot.Conclusions {
		if result.InvestigationID.String() != statement.InvestigationID {
			continue
		}
		switch result.Conclusion.Status {
		case investigation.SupportedExplanation, investigation.VerifiedCause:
		case investigation.Inconclusive:
			if kind == investigation.FindingCause {
				return false
			}
		default:
			return false
		}
		for _, finding := range result.Conclusion.Findings {
			if finding.Kind != kind || len(finding.EvidenceRefs) != len(statement.EvidenceRefs) {
				continue
			}
			if slices.EqualFunc(finding.EvidenceRefs, statement.EvidenceRefs, func(a, b investigation.EvidenceRef) bool {
				return a == b
			}) {
				return true
			}
			// A model can reorder citations without changing their identity.
			matches := true
			for _, ref := range finding.EvidenceRefs {
				if !slices.Contains(statement.EvidenceRefs, ref) {
					matches = false
					break
				}
			}
			if matches {
				return true
			}
		}
	}
	return false
}

func successfulPostmortemRefs(snapshot postmortemSnapshot, refs []investigation.EvidenceRef) bool {
	seen := make(map[uuid.UUID]bool, len(refs))
	for _, ref := range refs {
		if ref.ToolRunID == uuid.Nil || seen[ref.ToolRunID] {
			return false
		}
		seen[ref.ToolRunID] = true
		if !slices.ContainsFunc(snapshot.Observations, func(observation postmortemObservation) bool {
			return observation.ToolRunID == ref.ToolRunID && observation.Outcome == "succeeded"
		}) {
			return false
		}
	}
	return true
}

func knownPostmortemInvestigation(snapshot postmortemSnapshot, id string) bool {
	return id == "" || slices.ContainsFunc(snapshot.Conclusions, func(result postmortem.InvestigationResult) bool {
		return result.InvestigationID.String() == id
	})
}

func knownPostmortemEvent(snapshot postmortemSnapshot, entry postmortem.TimelineEntry) bool {
	if entry.At.IsZero() {
		return false
	}
	if len(entry.EvidenceRefs) > 0 {
		for _, ref := range entry.EvidenceRefs {
			if ref.ToolRunID == uuid.Nil || !slices.ContainsFunc(snapshot.Observations, func(observation postmortemObservation) bool {
				return observation.ToolRunID == ref.ToolRunID &&
					observation.InvestigationID.String() == entry.InvestigationID &&
					(entry.At.Equal(observation.StartedAt) || entry.At.Equal(observation.FinishedAt))
			}) {
				return false
			}
		}
		return true
	}
	if entry.InvestigationID != "" {
		return slices.ContainsFunc(snapshot.Timeline, func(event postmortem.TimelineEntry) bool {
			return event.InvestigationID == entry.InvestigationID && event.At.Equal(entry.At)
		})
	}
	return entry.At.Equal(snapshot.FirstSeenAt) || entry.At.Equal(snapshot.ResolvedAt) ||
		slices.ContainsFunc(snapshot.Alerts, func(alert postmortem.AlertEvent) bool {
			return alert.At.Equal(entry.At)
		})
}
