package agent

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	aserr "github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/errors"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/message"
	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/model"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/postmortem"
)

//go:embed postmortem.schema.json
var postmortemDraftSchema json.RawMessage

type postmortemSnapshot struct {
	IncidentID          uuid.UUID
	Title               string
	FirstSeenAt         time.Time
	ResolvedAt          time.Time
	Alerts              []postmortem.AlertEvent
	Timeline            []postmortem.TimelineEntry
	Conclusions         []postmortem.InvestigationResult
	Observations        []postmortemObservation
	Testimony           []postmortem.Message
	HumanInput          postmortem.HumanInput
	HumanInputFrom      string
	OperatorCorrections postmortem.Corrections
}

type postmortemObservation struct {
	InvestigationID uuid.UUID
	ToolRunID       uuid.UUID
	Purpose         string
	Summary         string
	Outcome         string
}

type postmortemReport struct {
	ExecutiveSummary    string                   `json:"executiveSummary"`
	Impact              string                   `json:"impact"`
	Detection           string                   `json:"detection"`
	Timeline            []postmortemMilestoneRef `json:"timeline"`
	RootCauses          []postmortemFindingRef   `json:"rootCauses"`
	ContributingFactors []postmortemFindingRef   `json:"contributingFactors"`
	Resolution          string                   `json:"resolution"`
	WhatWentWell        []string                 `json:"whatWentWell"`
	WhatWentWrong       []string                 `json:"whatWentWrong"`
	DetectionGaps       []string                 `json:"detectionGaps"`
	ActionItems         []postmortemAction       `json:"actionItems"`
	OpenQuestions       []string                 `json:"openQuestions"`
}

// postmortemFindingRef selects an assessed Finding in the supplied snapshot.
// FindingNumber is its one-based position, not a stored Finding identity.
type postmortemFindingRef struct {
	InvestigationID string `json:"investigationId"`
	FindingNumber   int    `json:"findingNumber"`
}

type postmortemMilestoneRef struct {
	MilestoneNumber int                         `json:"milestoneNumber"`
	Description     string                      `json:"description"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs"`
}

type postmortemAction struct {
	Title           string                      `json:"title"`
	Verification    string                      `json:"verification"`
	InvestigationID string                      `json:"investigationId"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs"`
}

// PostmortemDraft drafts an incident review using the configured model.
// The application owns publication, review state, and evidence validation.
func PostmortemDraft(chatModel model.ChatModel, modelSecret string) postmortem.DraftGenerator {
	if chatModel == nil {
		return nil
	}
	secrets := modelSecretForms(modelSecret)
	underlyingModel := chatModel
	if deployment, ok := chatModel.(deploymentModel); ok {
		underlyingModel = deployment.ChatModel
	}
	ollama, _ := underlyingModel.(*model.OllamaNativeChatModel)
	return func(ctx context.Context, input postmortem.GenerationInput, author string) (postmortem.Postmortem, error) {
		snapshot := newPostmortemSnapshot(input, author)
		encoded, err := json.Marshal(snapshot)
		if err != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		safe := redactModelSecret(string(encoded), secrets)
		if json.Unmarshal([]byte(safe), &snapshot) != nil {
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		prompt := []*message.Msg{
			message.NewMsg("system", message.RoleSystem, PostmortemInstructions),
			message.NewMsg("operator", message.RoleUser, safe),
		}
		// Ollama can truncate context instead of returning an overflow error.
		if ollama != nil {
			schema := model.ToolSchema{Function: model.ToolFunction{Parameters: postmortemDraftSchema}}
			if window := ollama.ContextSize(); window > 0 && ollama.CountTokens(prompt, []model.ToolSchema{schema}) >= window {
				return postmortem.Postmortem{}, postmortem.ErrSnapshotTooLarge
			}
		}
		response, err := model.GenerateStructuredOutput(ctx, chatModel, prompt, postmortemDraftSchema)
		if err != nil {
			if errors.Is(err, aserr.ErrModelContextLimit) {
				return postmortem.Postmortem{}, postmortem.ErrSnapshotTooLarge
			}
			if aserr.IsRetryable(err) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return postmortem.Postmortem{}, err
			}
			return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
		}
		return parsePostmortemReport(snapshot, []byte(redactModelSecret(string(response), secrets)))
	}
}

func newPostmortemSnapshot(input postmortem.GenerationInput, author string) postmortemSnapshot {
	snapshot := postmortemSnapshot{
		IncidentID:          input.IncidentID,
		Title:               input.Title,
		FirstSeenAt:         input.FirstSeenAt,
		ResolvedAt:          input.ResolvedAt,
		Alerts:              input.AlertEvents,
		Conclusions:         input.Results,
		Testimony:           input.Messages,
		HumanInput:          input.Human,
		HumanInputFrom:      author,
		OperatorCorrections: input.OperatorCorrections,
	}
	if !input.FirstSeenAt.IsZero() {
		snapshot.Timeline = append(snapshot.Timeline, postmortem.TimelineEntry{
			At:          input.FirstSeenAt,
			Description: "Incident first recorded",
		})
	}
	if !input.ResolvedAt.IsZero() {
		snapshot.Timeline = append(snapshot.Timeline, postmortem.TimelineEntry{
			At:          input.ResolvedAt,
			Description: "Incident marked resolved",
		})
	}
	for _, alert := range input.AlertEvents {
		snapshot.Timeline = append(snapshot.Timeline, postmortem.TimelineEntry{
			At:          alert.At,
			Description: alert.Title,
		})
	}
	snapshot.Timeline = append(snapshot.Timeline, input.InvestigationTimeline...)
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
		})
	}
	return snapshot
}

func parsePostmortemReport(snapshot postmortemSnapshot, raw []byte) (postmortem.Postmortem, error) {
	var report postmortemReport
	if !json.Valid(raw) {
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
	if len(report.Timeline) == 0 || report.RootCauses == nil || report.ContributingFactors == nil || report.ActionItems == nil {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}

	timeline, ok := resolvePostmortemTimeline(snapshot, report.Timeline)
	if !ok {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	rootCauses, ok := resolvePostmortemFindings(snapshot, report.RootCauses, investigation.FindingCause)
	if !ok {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}
	contributingFactors, ok := resolvePostmortemFindings(snapshot, report.ContributingFactors, investigation.FindingContributingFactor)
	if !ok {
		return postmortem.Postmortem{}, postmortem.ErrDraftGeneration
	}

	draft := postmortem.Postmortem{
		IncidentID:          snapshot.IncidentID,
		Status:              postmortem.StatusDraft,
		Revision:            1,
		Title:               snapshot.Title,
		ExecutiveSummary:    report.ExecutiveSummary,
		Impact:              report.Impact,
		Detection:           report.Detection,
		Timeline:            timeline,
		RootCauses:          rootCauses,
		ContributingFactors: contributingFactors,
		Resolution:          report.Resolution,
		WhatWentWell:        report.WhatWentWell,
		WhatWentWrong:       report.WhatWentWrong,
		DetectionGaps:       report.DetectionGaps,
		ActionItems:         make([]postmortem.ActionItem, 0, len(report.ActionItems)),
		OpenQuestions:       report.OpenQuestions,
	}
	for _, action := range report.ActionItems {
		if !validPostmortemText(action.Title) || len(action.Title) > 1024 ||
			!validPostmortemText(action.Verification) ||
			!successfulPostmortemRefs(snapshot, action.InvestigationID, action.EvidenceRefs) ||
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

// Resolve assessed statements and their complete citations from the supplied snapshot.
func resolvePostmortemFindings(snapshot postmortemSnapshot, refs []postmortemFindingRef, kind investigation.FindingKind) ([]postmortem.CitedStatement, bool) {
	statements := make([]postmortem.CitedStatement, 0, len(refs))
	for index, ref := range refs {
		if ref.FindingNumber <= 0 || slices.Contains(refs[:index], ref) {
			return nil, false
		}
		position := slices.IndexFunc(snapshot.Conclusions, func(result postmortem.InvestigationResult) bool {
			return result.InvestigationID.String() == ref.InvestigationID
		})
		if position < 0 {
			return nil, false
		}
		conclusion := snapshot.Conclusions[position].Conclusion
		switch conclusion.Status {
		case investigation.SupportedExplanation, investigation.VerifiedCause:
		case investigation.Inconclusive:
			if kind == investigation.FindingCause {
				return nil, false
			}
		default:
			return nil, false
		}
		if ref.FindingNumber > len(conclusion.Findings) {
			return nil, false
		}
		finding := conclusion.Findings[ref.FindingNumber-1]
		if finding.Kind != kind || !validPostmortemText(finding.Statement) || len(finding.EvidenceRefs) == 0 ||
			!successfulPostmortemRefs(snapshot, ref.InvestigationID, finding.EvidenceRefs) {
			return nil, false
		}
		statements = append(statements, postmortem.CitedStatement{
			InvestigationID: ref.InvestigationID,
			Statement:       finding.Statement,
			EvidenceRefs:    slices.Clone(finding.EvidenceRefs),
		})
	}
	return statements, true
}

func successfulPostmortemRefs(snapshot postmortemSnapshot, investigationID string, refs []investigation.EvidenceRef) bool {
	seen := make(map[uuid.UUID]bool, len(refs))
	for _, ref := range refs {
		if ref.ToolRunID == uuid.Nil || seen[ref.ToolRunID] {
			return false
		}
		seen[ref.ToolRunID] = true
		if !slices.ContainsFunc(snapshot.Observations, func(observation postmortemObservation) bool {
			return observation.ToolRunID == ref.ToolRunID && observation.Outcome == "succeeded" &&
				(investigationID == "" || observation.InvestigationID.String() == investigationID)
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

func resolvePostmortemTimeline(snapshot postmortemSnapshot, refs []postmortemMilestoneRef) ([]postmortem.TimelineEntry, bool) {
	timeline := make([]postmortem.TimelineEntry, 0, len(refs))
	seen := make(map[int]bool, len(refs))
	for _, ref := range refs {
		if ref.MilestoneNumber < 1 || ref.MilestoneNumber > len(snapshot.Timeline) ||
			seen[ref.MilestoneNumber] || !validPostmortemText(ref.Description) {
			return nil, false
		}
		seen[ref.MilestoneNumber] = true
		entry := snapshot.Timeline[ref.MilestoneNumber-1]
		if entry.At.IsZero() {
			return nil, false
		}
		if entry.InvestigationID == "" {
			if len(ref.EvidenceRefs) > 0 {
				return nil, false
			}
		} else if !successfulPostmortemRefs(snapshot, entry.InvestigationID, ref.EvidenceRefs) {
			return nil, false
		}
		entry.Description = ref.Description
		entry.EvidenceRefs = slices.Clone(ref.EvidenceRefs)
		timeline = append(timeline, entry)
	}
	slices.SortStableFunc(timeline, func(a, b postmortem.TimelineEntry) int {
		return a.At.Compare(b.At)
	})
	return timeline, true
}
