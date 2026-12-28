package storage

import (
	"context"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/execution"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"
)

func (p *Database) ExecutionToolRuns(ctx context.Context, org, chat, id uuid.UUID, limit int, cursor string) ([]execution.ToolActivity, string, error) {
	scope := "chat-tools/" + org.String() + "/" + chat.String() + "/" + id.String()
	value, after, err := decodeSortCursor(cursor, scope)
	if err != nil || value != "" {
		return nil, "", conversation.ErrBadCursor
	}
	limit = pageLimit(limit)
	params := dbgen.ListExecutionToolRunsParams{OrgID: org, ConversationID: chat, ExecutionID: id, RowLimit: int32(limit + 1), InterruptedReason: interruptedToolRunReason}
	if after != nil {
		params.AfterRun = *after
	}
	rows, err := p.queries.ListExecutionToolRuns(ctx, params)
	if err != nil {
		return nil, "", err
	}
	if len(rows) == 0 {
		return nil, "", conversation.ErrUnknown
	}
	var next string
	if len(rows) > limit {
		rows = rows[:limit]
		next = encodeSortCursor(scope, "", rows[limit-1].RunID)
	}
	items := make([]execution.ToolActivity, 0, len(rows))
	for _, row := range rows {
		if row.RunID == uuid.Nil {
			continue
		}
		run := execution.ToolActivity{
			ToolRunID: row.RunID,
			Tool:      row.Tool,
			Status:    row.Outcome,
			StartedAt: row.StartedAt.Time,
			Truncated: row.Truncated, ModelClipped: row.ModelClipped,
		}
		if row.FinishedAt.Valid {
			run.FinishedAt = &row.FinishedAt.Time
		}
		items = append(items, run)
	}
	return items, next, nil
}
