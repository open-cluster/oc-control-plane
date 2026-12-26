package storage

import (
	"context"
	"strconv"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) ConversationActivity(ctx context.Context, org, id uuid.UUID, limit int, cursor string) ([]conversation.Activity, string, error) {
	if _, err := p.WebConversation(ctx, org, id); err != nil {
		return nil, "", err
	}
	scope := "chat-activity/" + org.String() + "/" + id.String()
	position, runID, err := decodeSortCursor(cursor, scope)
	if err != nil {
		return nil, "", conversation.ErrBadCursor
	}
	limit = pageLimit(limit)
	params := dbgen.ListChatActivityParams{
		OrgID:             org,
		ConversationID:    id,
		RowLimit:          int32(limit + 1),
		InterruptedReason: interruptedToolRunReason,
	}
	if runID != nil {
		params.AfterSequence, err = strconv.ParseInt(position, 10, 64)
		if err != nil || params.AfterSequence < 1 {
			return nil, "", conversation.ErrBadCursor
		}
		params.AfterRun = *runID
	}
	rows, err := p.queries.ListChatActivity(ctx, params)
	if err != nil {
		return nil, "", err
	}
	var next string
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[limit-1]
		next = encodeSortCursor(scope, strconv.FormatInt(last.Sequence, 10), last.RunID)
	}
	items := make([]conversation.Activity, 0, len(rows))
	for _, row := range rows {
		item := conversation.Activity{
			Sequence:    row.Sequence,
			ExecutionID: row.ExecutionID,
			Status:      execution.Status(row.Status),
			Reason:      row.TerminalReason,
		}
		if row.RunID != uuid.Nil {
			item.Tool = &execution.ToolActivity{
				ToolRunID:    row.RunID,
				Tool:         row.Tool,
				Status:       row.Outcome,
				StartedAt:    row.StartedAt.Time,
				Truncated:    row.Truncated,
				ModelClipped: row.ModelClipped,
			}
			if row.FinishedAt.Valid {
				item.Tool.FinishedAt = &row.FinishedAt.Time
			}
		}
		items = append(items, item)
	}
	return items, next, nil
}
