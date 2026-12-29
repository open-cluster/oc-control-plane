package conversation

import (
	"context"
	"errors"
	"time"

	"github.com/agentscope-ai/agentscope-go/v2/pkg/agentscope/tool"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
	"github.com/open-cluster/oc-control-plane/internal/auth/authz"
	"github.com/open-cluster/oc-control-plane/internal/execution"
)

type Source string

const (
	SourceWeb   Source = "web"
	SourceSlack Source = "slack"
)

func (s Source) String() string {
	switch s {
	case SourceWeb:
		return string(SourceWeb)
	case SourceSlack:
		return string(SourceSlack)
	default:
		return "unrecognised"
	}
}

type Role int16

const (
	RoleUser Role = iota + 1
	RoleAssistant
)

func (r Role) String() string {
	switch r {
	case RoleUser:
		return "user"
	case RoleAssistant:
		return "assistant"
	default:
		return "unrecognised"
	}
}

const (
	MaxTitleLength      = 512
	MaxAuthorIDLength   = 256
	MaxAuthorNameLength = 256
)

var (
	ErrUnknown               = errors.New("conversation unknown")
	ErrIncidentUnknown       = errors.New("incident unknown")
	ErrBadCursor             = errors.New("after is not a page position from a previous response")
	ErrQueueFull             = errors.New("this organization has too much work waiting")
	ErrSteeringConflict      = errors.New("the Chat execution is not accepting steering")
	ErrClientMessageConflict = errors.New("client message ID already names different input")
	ErrChatUnavailable       = errors.New("this deployment has no model provider configured for Chat")
	ErrInputConflict         = errors.New("the question is no longer pending or already has a different answer")
	ErrInvalidInputAnswer    = errors.New("the answer does not match the pending questions")
)

type Conversation struct {
	ProjectID        uuid.UUID
	Pinned, Archived bool
	ID               uuid.UUID
	IncidentID       uuid.UUID
	Source           Source
	Title            string
	CreatedBy        string
	CreatedAt        time.Time
	LastActivityAt   time.Time
}

type Message struct {
	ReplyFormat, OpenUILang string
	Attachments             []attachment.File
	WindowFrom, WindowUntil time.Time
	Sequence                int64
	Role                    Role
	AuthorID                string
	AuthorName              string
	Text                    string
	SourceReference         string
	ExecutionID             uuid.UUID
	SteeringStatus          string
	ExecutionStatus         string
	ExecutionReason         string
	CreatedAt               time.Time
}

type NewConversation struct {
	ProjectID  uuid.UUID
	IncidentID uuid.UUID
	Source     Source
	Title      string
	CreatedBy  string
}

type NewMessage struct {
	ReplyFormat, OpenUILang string
	AttachmentIDs           []uuid.UUID
	Window                  *Window
	Role                    Role
	AuthorID                string
	AuthorName              string
	Text                    string
}

type AcceptedMessage struct {
	Message     Message
	ExecutionID uuid.UUID
	Status      execution.Status
}

// TruncateText keeps at most limit Unicode code points.
func TruncateText(text string, limit int) string {
	runes := []rune(text)
	if len(runes) <= limit {
		return text
	}
	return string(runes[:limit])
}

type Page struct {
	ProjectID  uuid.UUID
	Pinned     *bool
	Archived   bool
	Limit      int
	After      string
	Sort       string
	Descending bool
	Search     string
	Incident   uuid.UUID
}

type List struct {
	Conversations []Conversation
	Next          string
}

type MessagePage struct {
	Messages []Message
	Next     string
}

type Store interface {
	ExecutionToolRuns(ctx context.Context, org, chat, id uuid.UUID, limit int, cursor string) ([]execution.ToolActivity, string, error)
	OpenConversation(ctx context.Context, who authz.Principal, org uuid.UUID,
		wanted NewConversation) (Conversation, error)
	QueryConversations(ctx context.Context, who authz.Principal,
		org uuid.UUID, page Page) (List, error)
	ConversationDetail(ctx context.Context, who authz.Principal, org, id uuid.UUID) (Conversation, error)
	SetConversationPreferences(ctx context.Context, who authz.Principal, org, id uuid.UUID, changes Preferences) error
	UpdateConversation(ctx context.Context, who authz.Principal, org, id uuid.UUID, changes Changes) error
	DeleteConversation(ctx context.Context, who authz.Principal, org, id uuid.UUID) error
	ConversationMessages(ctx context.Context, org, id uuid.UUID, limit int, cursor string) (MessagePage, error)
	AdmitConversationMessage(ctx context.Context, who authz.Principal, org, id, clientMessageID uuid.UUID, input NewMessage, replayOnly bool) (AcceptedMessage, error)
	SteerChatExecution(ctx context.Context, who authz.Principal, org, chat, id, clientMessageID uuid.UUID, input NewMessage) (Message, error)
	ChatExecutionSnapshot(ctx context.Context, viewer authz.Principal, org, chat, id uuid.UUID) (execution.Snapshot, error)
	AnswerChatInput(ctx context.Context, who authz.Principal, org, chat, id, occurrence uuid.UUID, answer tool.AskUserMetadata) error
	CancelChatExecution(ctx context.Context, who authz.Principal, org, chat, id uuid.UUID) (execution.Snapshot, error)
}
