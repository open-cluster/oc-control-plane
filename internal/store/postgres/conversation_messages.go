package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) ConversationMessages(ctx context.Context, org, id uuid.UUID, limit int, cursor string) (conversation.MessagePage, error) {
	if _, err := p.WebConversation(ctx, org, id); err != nil {
		return conversation.MessagePage{}, err
	}
	scope := "conversation-messages/" + org.String() + "/" + id.String()
	position, cursorID, err := decodeSortCursor(cursor, scope)
	if err != nil {
		return conversation.MessagePage{}, conversation.ErrBadCursor
	}
	var after int64
	if cursorID != nil {
		after, err = strconv.ParseInt(position, 10, 64)
		if err != nil || after < 1 || *cursorID != id {
			return conversation.MessagePage{}, conversation.ErrBadCursor
		}
	}
	limit = pageLimit(limit)
	rows, err := p.queries.ListWebConversationMessages(ctx, dbgen.ListWebConversationMessagesParams{
		OrgID:          org,
		ConversationID: id,
		AfterSequence:  after,
		RowLimit:       int32(limit + 1),
	})
	if err != nil {
		return conversation.MessagePage{}, fmt.Errorf("reading a Conversation's Messages: %w", err)
	}
	page := conversation.MessagePage{Messages: make([]conversation.Message, 0, len(rows))}
	for _, row := range rows {
		page.Messages = append(page.Messages, conversation.Message{
			Sequence:        row.Sequence,
			Role:            conversation.Role(row.Role),
			AuthorID:        row.AuthorID,
			AuthorName:      row.AuthorName,
			Text:            row.Text,
			SourceReference: row.SourceReference,
			CreatedAt:       row.CreatedAt,
			WindowFrom:      row.WindowFrom,
			WindowUntil:     row.WindowUntil,
			ExecutionID:     row.ExecutionID,
			SteeringStatus:  row.SteeringStatus,
			ExecutionStatus: row.ExecutionStatus,
			ExecutionReason: row.ExecutionReason,
			ReplyFormat:     row.ReplyFormat,
			OpenUILang:      row.OpenuiLang,
		})
		if err := json.Unmarshal(row.Attachments, &page.Messages[len(page.Messages)-1].Attachments); err != nil {
			return conversation.MessagePage{}, err
		}
	}
	if len(page.Messages) > limit {
		page.Messages = page.Messages[:limit]
		last := page.Messages[limit-1]
		page.Next = encodeSortCursor(scope, strconv.FormatInt(last.Sequence, 10), id)
	}
	return page, nil
}
