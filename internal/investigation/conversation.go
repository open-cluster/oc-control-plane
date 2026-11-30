package investigation

import (
	"time"

	"github.com/google/uuid"
)

type AssignedMessage struct {
	Sequence  int64     `json:"sequence"`
	Author    string    `json:"author"`
	CreatedAt time.Time `json:"createdAt"`
	Text      string    `json:"text"`
}

type ConversationOrigin struct {
	IntegrationID uuid.UUID
	Channel       string
	Thread        string
}

type EvidenceRef struct {
	ToolRunID uuid.UUID `json:"toolRunId"`
}
