package investigation

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

type Status int16

const (
	StatusRunning Status = iota + 1
	StatusConcluded
	StatusFailed
	StatusCancelled
)

func (s Status) String() string {
	switch s {
	case StatusRunning:
		return "running"
	case StatusConcluded:
		return "concluded"
	case StatusFailed:
		return "failed"
	case StatusCancelled:
		return "cancelled"
	default:
		return "unrecognised"
	}
}

func (s Status) PublicStatus(claimed bool) string {
	if s == StatusRunning && !claimed {
		return "queued"
	}
	return s.String()
}

type RunOutcome int16

const (
	RunSucceeded RunOutcome = iota + 1
	RunFailed
)

type Finding struct {
	Statement    string        `json:"statement"`
	Kind         FindingKind   `json:"kind,omitempty"`
	Mechanism    string        `json:"mechanism,omitempty"`
	EvidenceRefs []EvidenceRef `json:"evidenceRefs,omitempty"`
}

type Conclusion struct {
	Status      ConclusionStatus   `json:"status,omitempty"`
	Summary     string             `json:"summary"`
	Impact      Impact             `json:"impact"`
	Findings    []Finding          `json:"findings"`
	Hypotheses  []HypothesisResult `json:"hypotheses"`
	Actions     []ActionProposal   `json:"actions"`
	Limitations []Limitation       `json:"limitations"`
}

type ConclusionStatus string

const (
	VerifiedCause        ConclusionStatus = "verified_cause"
	SupportedExplanation ConclusionStatus = "supported_explanation"
	Inconclusive         ConclusionStatus = "inconclusive"
	HistoricalAnswerOnly ConclusionStatus = "answer_only"
)

type Impact struct {
	Summary      string        `json:"summary"`
	EvidenceRefs []EvidenceRef `json:"evidenceRefs,omitempty"`
}

type FindingKind string

const (
	FindingCause              FindingKind = "cause"
	FindingContributingFactor FindingKind = "contributing_factor"
	FindingObservation        FindingKind = "observation"
)

type HypothesisStatus string

const (
	HypothesisSupported  HypothesisStatus = "supported"
	HypothesisRuledOut   HypothesisStatus = "ruled_out"
	HypothesisUnresolved HypothesisStatus = "unresolved"
)

type HypothesisResult struct {
	Statement    string           `json:"statement"`
	Status       HypothesisStatus `json:"status"`
	Test         string           `json:"test"`
	EvidenceRefs []EvidenceRef    `json:"evidenceRefs,omitempty"`
}

type ActionProposal struct {
	Title        string        `json:"title"`
	Rationale    string        `json:"rationale"`
	Verification string        `json:"verification"`
	EvidenceRefs []EvidenceRef `json:"evidenceRefs,omitempty"`
}

type Limitation struct {
	Type         string        `json:"type,omitempty"`
	Statement    string        `json:"statement"`
	EvidenceRefs []EvidenceRef `json:"evidenceRefs,omitempty"`
}

const (
	MaxConclusionActions = 8
	MaxActionTextLength  = 512
	MaxSummaryLength     = 4096
)

type Usage struct {
	InputTokens  int64
	OutputTokens int64
}

func (u Usage) Add(other Usage) Usage {
	return Usage{
		InputTokens:  u.InputTokens + other.InputTokens,
		OutputTokens: u.OutputTokens + other.OutputTokens,
	}
}

type Investigation struct {
	ExecutionID         uuid.UUID
	ID                  uuid.UUID
	IncidentID          uuid.UUID
	ConversationID      uuid.UUID
	Subject             string
	WindowFrom          time.Time
	WindowUntil         time.Time
	Status              Status
	Claimed             bool
	Conclusion          Conclusion
	Historical          HistoricalCitations
	EvidenceUnavailable bool
	StoppedBy           string
	Error               string
	Usage               Usage
	CreatedAt           time.Time
	ConcludedAt         time.Time
}

const InterruptedToolRunReason = "execution ended before Tool completion"

type ToolRun struct {
	ID              uuid.UUID
	IntegrationID   uuid.UUID
	Tool            string
	Purpose         string
	Arguments       map[string]any
	WindowFrom      time.Time
	WindowUntil     time.Time
	WindowApplied   *bool
	Outcome         RunOutcome
	Truncated       bool
	Summary         string
	Sources         []string
	StartedAt       time.Time
	FinishedAt      time.Time
	Error           string
	Content         any
	ObservationText *string `json:"-"`
	ModelClipped    bool
	IntegrationName string
	IntegrationType string
}

// ToolRunRead includes the retained address of evidence written before UUID citations.
type ToolRunRead struct {
	ToolRun
	Ordinal int
}

// ToolRunObservationOwner identifies the protected Investigation or web Chat scope.
type ToolRunObservationOwner struct {
	InvestigationID uuid.UUID
	ConversationID  uuid.UUID
	ExecutionID     uuid.UUID
}

type NewInvestigation struct {
	IncidentID     uuid.UUID
	ConversationID uuid.UUID
	Subject        string
	WindowFrom     time.Time
	WindowUntil    time.Time
	RequestKey     string
	RequestHash    [32]byte
	ReplayOnly     bool
}

var (
	ErrRequestConflict  = errors.New("Idempotency-Key already names a different Investigation request")
	ErrAgentUnavailable = errors.New("this deployment has no model provider configured, so it cannot investigate")
)

type Trigger struct {
	IncidentID    uuid.UUID
	IntegrationID uuid.UUID
	Title         string
	Labels        map[string]string
	Annotations   map[string]string
	GeneratorURL  string
	FirstSeenAt   time.Time
	LastSeenAt    time.Time
	Resolved      bool
}

type Page struct {
	Limit int
	After string
}

type Query struct {
	Page       Page
	IncidentID uuid.UUID
	Search     string
	Status     Status
	Started    bool // Distinguishes running from queued when Status is StatusRunning.
}

// Summary is the compact list representation; details contain the full Conclusion.
type Summary struct {
	ID               uuid.UUID        `json:"id"`
	IncidentID       uuid.UUID        `json:"incidentId,omitzero"`
	ConversationID   uuid.UUID        `json:"conversationId,omitzero"`
	Subject          string           `json:"subject"`
	Status           string           `json:"status"`
	WindowFrom       time.Time        `json:"windowFrom"`
	WindowUntil      time.Time        `json:"windowUntil"`
	ConclusionStatus ConclusionStatus `json:"conclusionStatus,omitempty"`
	Summary          string           `json:"summary,omitempty"`
	CreatedAt        time.Time        `json:"createdAt"`
	ConcludedAt      time.Time        `json:"concludedAt,omitzero"`
}

type List struct {
	Investigations []Summary
	Next           string
}
