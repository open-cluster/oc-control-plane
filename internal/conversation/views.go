package conversation

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/attachment"

	"github.com/open-cluster/oc-control-plane/internal/execution"
)

type errorView struct {
	Error string `json:"error"`
}

type conversationView struct {
	ProjectID      string `json:"projectId,omitempty"`
	Pinned         bool   `json:"pinned"`
	Archived       bool   `json:"archived"`
	ID             string `json:"id"`
	Title          string `json:"title"`
	Source         string `json:"source"`
	IncidentID     string `json:"incidentId,omitempty"`
	CreatedBy      string `json:"createdBy,omitempty"`
	CreatedAt      string `json:"createdAt"`
	LastActivityAt string `json:"lastActivityAt"`
}

type messageView struct {
	ContentFormat   string            `json:"contentFormat,omitempty"`
	ReplyFormat     string            `json:"replyFormat,omitempty"`
	Attachments     []attachment.File `json:"attachments,omitempty"`
	WindowFrom      string            `json:"windowFrom"`
	WindowUntil     string            `json:"windowUntil"`
	Sequence        int64             `json:"sequence"`
	Role            string            `json:"role"`
	AuthorID        string            `json:"authorId,omitempty"`
	AuthorName      string            `json:"authorName,omitempty"`
	Text            string            `json:"text"`
	SourceReference string            `json:"sourceReference,omitempty"`
	ExecutionID     uuid.UUID         `json:"executionId,omitzero"`
	ExecutionStatus string            `json:"executionStatus,omitempty"`
	ExecutionReason string            `json:"executionReason,omitempty"`
	SteeringStatus  string            `json:"steeringStatus,omitempty"`
	CreatedAt       string            `json:"createdAt"`
}

type messageAcceptedView struct {
	Sequence    int64            `json:"sequence"`
	ExecutionID uuid.UUID        `json:"executionId"`
	Status      execution.Status `json:"status"`
	EventsURL   string           `json:"eventsUrl"`
}

func conversationViewOf(conversation Conversation) conversationView {
	view := conversationView{
		Pinned:         conversation.Pinned,
		Archived:       conversation.Archived,
		ID:             conversation.ID.String(),
		Title:          conversation.Title,
		Source:         conversation.Source.String(),
		CreatedAt:      stamp(conversation.CreatedAt),
		LastActivityAt: stamp(conversation.LastActivityAt),
		CreatedBy:      conversation.CreatedBy,
	}
	if conversation.ProjectID != uuid.Nil {
		view.ProjectID = conversation.ProjectID.String()
	}
	if conversation.IncidentID != uuid.Nil {
		view.IncidentID = conversation.IncidentID.String()
	}
	return view
}

func messageViewOf(message Message) messageView {
	view := messageView{
		Attachments:     message.Attachments,
		Sequence:        message.Sequence,
		Role:            message.Role.String(),
		AuthorID:        message.AuthorID,
		AuthorName:      message.AuthorName,
		Text:            message.Text,
		ExecutionID:     message.ExecutionID,
		SteeringStatus:  message.SteeringStatus,
		ExecutionStatus: message.ExecutionStatus,
		ExecutionReason: message.ExecutionReason,
		SourceReference: message.SourceReference,
		CreatedAt:       stamp(message.CreatedAt),
	}
	if !message.WindowFrom.IsZero() {
		view.WindowFrom = message.WindowFrom.UTC().Format(time.RFC3339Nano)
		view.WindowUntil = message.WindowUntil.UTC().Format(time.RFC3339Nano)
	}
	return view
}

func stamp(at time.Time) string {
	if at.IsZero() {
		return ""
	}
	return at.UTC().Format(time.RFC3339Nano)
}

func writeJSON(writer http.ResponseWriter, status int, body any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(body)
}
