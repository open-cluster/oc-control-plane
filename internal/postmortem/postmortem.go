package postmortem

import (
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/investigation"
)

const NeedsHumanInput = "Needs human input."

type Status string

const (
	StatusDraft    Status = "draft"
	StatusReviewed Status = "reviewed"
)

var (
	ErrUnknown             = errors.New("postmortem unknown")
	ErrNotEligible         = errors.New("incident is not resolved")
	ErrAlreadyExists       = errors.New("postmortem already exists")
	ErrAlreadyReviewed     = errors.New("postmortem is already reviewed")
	ErrDraftGeneration     = errors.New("postmortem draft generation failed")
	ErrSnapshotTooLarge    = errors.New("postmortem incident snapshot is too large")
	ErrRevisionChanged     = errors.New("postmortem changed during generation")
	ErrSourceChanged       = errors.New("postmortem testimony source changed during generation")
	ErrUnavailableEvidence = errors.New("postmortem correction cites unavailable evidence")
)

type TimelineEntry struct {
	At              time.Time                   `json:"at"`
	Description     string                      `json:"description"`
	InvestigationID string                      `json:"investigationId,omitempty"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs,omitempty"`
}

type CitedStatement struct {
	InvestigationID string                      `json:"investigationId,omitempty"`
	Statement       string                      `json:"statement"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs,omitempty"`
}

type ActionItem struct {
	Title           string                      `json:"title"`
	Owner           string                      `json:"owner"`
	Deadline        string                      `json:"deadline"`
	Verification    string                      `json:"verification"`
	InvestigationID string                      `json:"investigationId,omitempty"`
	EvidenceRefs    []investigation.EvidenceRef `json:"evidenceRefs,omitempty"`
}

type Postmortem struct {
	IncidentID          uuid.UUID        `json:"incidentId"`
	Status              Status           `json:"status"`
	Revision            int              `json:"revision"`
	Title               string           `json:"title"`
	ExecutiveSummary    string           `json:"executiveSummary"`
	Impact              string           `json:"impact"`
	Detection           string           `json:"detection"`
	Timeline            []TimelineEntry  `json:"timeline"`
	RootCauses          []CitedStatement `json:"rootCauses"`
	ContributingFactors []CitedStatement `json:"contributingFactors"`
	Resolution          string           `json:"resolution"`
	WhatWentWell        []string         `json:"whatWentWell"`
	WhatWentWrong       []string         `json:"whatWentWrong"`
	DetectionGaps       []string         `json:"detectionGaps"`
	ActionItems         []ActionItem     `json:"actionItems"`
	OpenQuestions       []string         `json:"openQuestions"`
	CreatedAt           time.Time        `json:"createdAt"`
	UpdatedAt           time.Time        `json:"updatedAt"`
	ReviewedAt          time.Time        `json:"reviewedAt,omitempty"`
	ReviewedByUserID    *uuid.UUID       `json:"reviewedByUserId,omitempty"`
	historical          investigation.HistoricalCitations
	manualFields        map[string]bool
}

func (document Postmortem) MarshalJSON() ([]byte, error) {
	type fields Postmortem
	encoded, err := json.Marshal(fields(document))
	if err != nil {
		return nil, err
	}
	return investigation.WithHistoricalCitations(encoded, document.historical)
}

// MarshalStored retains field ownership in the database document without
// exposing it through the public Postmortem API.
func MarshalStored(document Postmortem) ([]byte, error) {
	encoded, err := json.Marshal(document)
	if err != nil || len(document.manualFields) == 0 {
		return encoded, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		return nil, err
	}
	manual, err := json.Marshal(document.manualFields)
	if err != nil {
		return nil, err
	}
	fields["_manualFields"] = manual
	return json.Marshal(fields)
}

func (document *Postmortem) UnmarshalJSON(encoded []byte) error {
	type fields Postmortem
	var decoded fields
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		return err
	}
	historical, err := investigation.ReadHistoricalCitations(encoded, "timeline", "rootCauses", "contributingFactors", "actionItems")
	if err != nil {
		return err
	}
	var metadata struct {
		ManualFields map[string]bool `json:"_manualFields"`
	}
	if err := json.Unmarshal(encoded, &metadata); err != nil {
		return err
	}
	*document = Postmortem(decoded)
	document.historical = historical
	document.manualFields = metadata.ManualFields
	return nil
}

type AlertEvent struct {
	Title   string
	Summary string
	At      time.Time
}

type Message struct {
	ConversationID uuid.UUID `json:"-"`
	Author         string
	Text           string
	At             time.Time
}

type HumanInput struct {
	Impact        string   `json:"impact"`
	Resolution    string   `json:"resolution"`
	WhatWentWell  []string `json:"whatWentWell"`
	WhatWentWrong []string `json:"whatWentWrong"`
	DetectionGaps []string `json:"detectionGaps"`
}

type GenerationInput struct {
	IncidentID            uuid.UUID
	Title                 string
	FirstSeenAt           time.Time
	ResolvedAt            time.Time
	AlertEvents           []AlertEvent
	Runs                  []RunEvidence
	InvestigationTimeline []TimelineEntry
	Results               []InvestigationResult
	Messages              []Message
	Human                 HumanInput
}

type RunEvidence struct {
	InvestigationID uuid.UUID
	Run             investigation.ToolRun
}

type InvestigationResult struct {
	InvestigationID uuid.UUID
	Conclusion      investigation.Conclusion
}

func (document *Postmortem) markManual(field string) {
	if document.manualFields == nil {
		document.manualFields = make(map[string]bool)
	}
	document.manualFields[field] = true
}

// PreserveManualFields protects explicitly corrected values when a new
// Incident snapshot is used to regenerate the rest of the document.
func PreserveManualFields(current, draft Postmortem) Postmortem {
	for field := range current.manualFields {
		switch field {
		case "title":
			draft.Title = current.Title
		case "executiveSummary":
			draft.ExecutiveSummary = current.ExecutiveSummary
		case "impact":
			draft.Impact = current.Impact
		case "detection":
			draft.Detection = current.Detection
		case "timeline":
			draft.Timeline = append([]TimelineEntry{}, current.Timeline...)
		case "rootCauses":
			draft.RootCauses = append([]CitedStatement{}, current.RootCauses...)
		case "contributingFactors":
			draft.ContributingFactors = append([]CitedStatement{}, current.ContributingFactors...)
		case "resolution":
			draft.Resolution = current.Resolution
		case "whatWentWell":
			draft.WhatWentWell = append([]string{}, current.WhatWentWell...)
		case "whatWentWrong":
			draft.WhatWentWrong = append([]string{}, current.WhatWentWrong...)
		case "detectionGaps":
			draft.DetectionGaps = append([]string{}, current.DetectionGaps...)
		case "actionItems":
			draft.ActionItems = append([]ActionItem{}, current.ActionItems...)
		case "openQuestions":
			draft.OpenQuestions = append([]string{}, current.OpenQuestions...)
		}
	}
	draft.manualFields = maps.Clone(current.manualFields)
	return draft
}

// MarkHumanInput treats supplied operator fields as authoritative across
// later regeneration requests.
func MarkHumanInput(draft Postmortem, human HumanInput) Postmortem {
	if strings.TrimSpace(human.Impact) != "" {
		draft.Impact = human.Impact
		draft.markManual("impact")
	}
	if strings.TrimSpace(human.Resolution) != "" {
		draft.Resolution = human.Resolution
		draft.markManual("resolution")
	}
	if len(human.WhatWentWell) > 0 {
		draft.WhatWentWell = append([]string{}, human.WhatWentWell...)
		draft.markManual("whatWentWell")
	}
	if len(human.WhatWentWrong) > 0 {
		draft.WhatWentWrong = append([]string{}, human.WhatWentWrong...)
		draft.markManual("whatWentWrong")
	}
	if len(human.DetectionGaps) > 0 {
		draft.DetectionGaps = append([]string{}, human.DetectionGaps...)
		draft.markManual("detectionGaps")
	}
	return draft
}

func ApplyCorrections(document Postmortem, corrections Corrections) Postmortem {
	document.historical = maps.Clone(document.historical)
	document.manualFields = maps.Clone(document.manualFields)
	if corrections.Title != nil {
		document.Title = *corrections.Title
		document.markManual("title")
	}
	if corrections.ExecutiveSummary != nil {
		document.ExecutiveSummary = *corrections.ExecutiveSummary
		document.markManual("executiveSummary")
	}
	if corrections.Impact != nil {
		document.Impact = *corrections.Impact
		document.markManual("impact")
	}
	if corrections.Detection != nil {
		document.Detection = *corrections.Detection
		document.markManual("detection")
	}
	if corrections.Timeline != nil {
		document.Timeline = append([]TimelineEntry{}, (*corrections.Timeline)...)
		delete(document.historical, "timeline")
		document.markManual("timeline")
	}
	if corrections.RootCauses != nil {
		document.RootCauses = append([]CitedStatement{}, (*corrections.RootCauses)...)
		delete(document.historical, "rootCauses")
		document.markManual("rootCauses")
	}
	if corrections.ContributingFactors != nil {
		document.ContributingFactors = append([]CitedStatement{}, (*corrections.ContributingFactors)...)
		delete(document.historical, "contributingFactors")
		document.markManual("contributingFactors")
	}
	if corrections.Resolution != nil {
		document.Resolution = *corrections.Resolution
		document.markManual("resolution")
	}
	if corrections.WhatWentWell != nil {
		document.WhatWentWell = append([]string{}, (*corrections.WhatWentWell)...)
		document.markManual("whatWentWell")
	}
	if corrections.WhatWentWrong != nil {
		document.WhatWentWrong = append([]string{}, (*corrections.WhatWentWrong)...)
		document.markManual("whatWentWrong")
	}
	if corrections.DetectionGaps != nil {
		document.DetectionGaps = append([]string{}, (*corrections.DetectionGaps)...)
		document.markManual("detectionGaps")
	}
	if corrections.ActionItems != nil {
		document.ActionItems = append([]ActionItem{}, (*corrections.ActionItems)...)
		delete(document.historical, "actionItems")
		document.markManual("actionItems")
	}
	if corrections.OpenQuestions != nil {
		document.OpenQuestions = append([]string{}, (*corrections.OpenQuestions)...)
		document.markManual("openQuestions")
	}
	return document
}
