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
	LeaseToken       uuid.UUID         `json:"-"`
	DraftID          string            `json:"-"`
	SteeringRevision int64             `json:"steeringRevision,omitempty"`
	DraftText        string            `json:"draftText,omitempty"`
	Message          *CommittedMessage `json:"message,omitempty"`
	ConclusionURL    string            `json:"conclusionUrl,omitempty"`
	Tools            []ToolActivity    `json:"tools"`
	PendingInput     *PendingInput     `json:"pendingInput,omitempty"`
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
	ToolRunID  uuid.UUID  `json:"toolRunId"`
	Tool       string     `json:"tool"`
	Status     string     `json:"status"`
	StartedAt  time.Time  `json:"startedAt"`
	FinishedAt *time.Time `json:"finishedAt,omitempty"`
	Truncated  bool       `json:"truncated"`
}

func (snapshot Snapshot) Terminal() bool {
	switch snapshot.Status {
	case Completed, Failed, Cancelled:
		return true
	default:
		return false
	}
}
