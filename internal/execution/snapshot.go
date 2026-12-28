package execution

import (
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
	"github.com/google/uuid"
)

// Snapshot is the public projection of an authorized Chat or Investigation execution.
type Snapshot struct {
	ExecutionID      uuid.UUID         `json:"executionId,omitzero"`
	ConversationID   uuid.UUID         `json:"conversationId,omitzero"`
	InvestigationID  uuid.UUID         `json:"investigationId,omitzero"`
	Status           Status            `json:"status"`
	Reason           string            `json:"reason,omitempty"`
	Usage            Usage             `json:"usage,omitzero"`
	LeaseToken       uuid.UUID         `json:"-"`
	DraftID          string            `json:"-"`
	SteeringRevision int64             `json:"steeringRevision,omitempty"`
	DraftText        string            `json:"draftText,omitempty"`
	Message          *CommittedMessage `json:"message,omitempty"`
	ConclusionURL    string            `json:"conclusionUrl,omitempty"`
	Tools            []ToolActivity    `json:"tools"`
	PendingInput     *PendingInput     `json:"pendingInput,omitempty"`
}

// Usage reports observed model tokens, excluding unreported or interrupted calls.
type Usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

func FailureMessage(reason string) string {
	switch reason {
	case "deadline_exceeded":
		return "Time ran out. Review the collected evidence and narrow the next request."
	case "iteration_limit":
		return "The iteration limit was reached. Review the collected evidence and narrow the next request."
	case "invalid_checkpoint":
		return "The saved reply could not be resumed. Start a new request."
	case "invalid_conclusion":
		return "The Conclusion could not be verified. Review the collected evidence."
	case "model_error":
		return "The model could not complete the reply. Check provider availability and retry."
	case "input_unavailable", "attachment_unavailable", "attachment_storage_unavailable":
		return "A required input is unavailable. Check access and resend it."
	default:
		return "OpenCluster could not complete this reply."
	}
}

type PendingInput struct {
	OccurrenceID uuid.UUID              `json:"occurrenceId"`
	Questions    []tool.AskUserQuestion `json:"questions"`
}

type CommittedMessage struct {
	Sequence int64  `json:"sequence"`
	Text     string `json:"text"`
}

type ToolActivity struct {
	ToolRunID    uuid.UUID  `json:"toolRunId"`
	Tool         string     `json:"tool"`
	Status       string     `json:"status"`
	StartedAt    time.Time  `json:"startedAt"`
	FinishedAt   *time.Time `json:"finishedAt,omitempty"`
	ModelClipped bool       `json:"modelClipped,omitempty"`
	Truncated    bool       `json:"truncated"`
}

func (snapshot Snapshot) Terminal() bool {
	switch snapshot.Status {
	case Completed, Failed, Cancelled:
		return true
	default:
		return false
	}
}
