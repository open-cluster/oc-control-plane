package storage

import (
	"github.com/google/uuid"
	"github.com/riverqueue/river"
)

const ChatTitleQueue = "chat_title"

type ChatTitleJob struct {
	OrgID          uuid.UUID `json:"orgId"`
	ConversationID uuid.UUID `json:"conversationId"`
}

func (ChatTitleJob) Kind() string { return "chat_title" }

func (ChatTitleJob) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		Queue:       ChatTitleQueue,
		MaxAttempts: 1,
		UniqueOpts:  river.UniqueOpts{ByArgs: true},
	}
}
