package storage

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
	"github.com/open-cluster/oc-control-plane/internal/investigation"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/internal/dbgen"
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
	pool, err := p.poolForOrganization(org)
	if err != nil {
		return conversation.MessagePage{}, err
	}
	limit = pageLimit(limit)
	rows, err := pool.Query(ctx, `
		SELECT m.sequence, m.role, m.author_id, m.author_name, m.text, m.source_reference,
		       m.investigation_id, m.created_at, m.window_from, m.window_until, e.execution_id
		  FROM conversation_message m
		  JOIN conversation c USING (org_id, conversation_id)
		  LEFT JOIN investigation i ON i.org_id = m.org_id AND i.investigation_id = m.investigation_id
		  LEFT JOIN agent_execution e ON e.org_id = m.org_id AND e.conversation_id = m.conversation_id
		    AND e.message_sequence = m.sequence AND m.role = 1
		 WHERE m.org_id = $1 AND m.conversation_id = $2
		   AND c.source = 'web' AND c.deleted_at IS NULL AND m.sequence > $3
		   AND (m.role <> 2 OR `+webInvestigationSource+`)
		 ORDER BY m.sequence LIMIT $4`, org, id, after, limit+1)
	if err != nil {
		return conversation.MessagePage{}, fmt.Errorf("reading a Conversation's Messages: %w", err)
	}
	defer rows.Close()
	page := conversation.MessagePage{Messages: make([]conversation.Message, 0, limit+1)}
	for rows.Next() {
		var row dbgen.AcceptedConversationMessageRow
		var execution uuid.NullUUID
		if err := rows.Scan(&row.Sequence, &row.Role, &row.AuthorID, &row.AuthorName, &row.Text,
			&row.SourceReference, &row.InvestigationID, &row.CreatedAt, &row.WindowFrom, &row.WindowUntil, &execution); err != nil {
			return conversation.MessagePage{}, fmt.Errorf("scanning a Message: %w", err)
		}
		message := conversationMessageFromRow(row)
		message.ExecutionID = execution.UUID
		page.Messages = append(page.Messages, message)
	}
	if err := rows.Err(); err != nil {
		return conversation.MessagePage{}, err
	}
	if len(page.Messages) > limit {
		page.Messages = page.Messages[:limit]
		last := page.Messages[limit-1]
		page.Next = encodeSortCursor(scope, strconv.FormatInt(last.Sequence, 10), id)
	}
	return page, nil
}

func (p *Database) ConversationTurns(
	ctx context.Context, organization uuid.UUID, id uuid.UUID, limit int, cursor string,
) (conversation.TurnPage, error) {
	_, err := p.WebConversation(ctx, organization, id)
	if err != nil {
		return conversation.TurnPage{}, err
	}
	pool, err := p.poolForOrganization(organization)
	if err != nil {
		return conversation.TurnPage{}, err
	}
	scope := "conversation-turns/" + organization.String() + "/" + id.String() + "/turn,investigationId"
	value, afterID, err := decodeSortCursor(cursor, scope)
	if err != nil {
		return conversation.TurnPage{}, conversation.ErrBadCursor
	}
	var after int64
	if afterID != nil {
		after, err = strconv.ParseInt(value, 10, 32)
		if err != nil || after < 1 || *afterID == uuid.Nil {
			return conversation.TurnPage{}, conversation.ErrBadCursor
		}
	}
	limit = pageLimit(limit)
	rows, err := pool.Query(ctx, `
		SELECT investigation_id, turn, status, stopped_by, error, created_at, concluded_at,
		       `+runningAgentInvestigation+`
		  FROM investigation i
		 WHERE org_id = $1 AND conversation_id = $2 AND turn IS NOT NULL
		   AND EXISTS (SELECT 1 FROM conversation c
		                WHERE c.org_id = $1 AND c.conversation_id = $2 AND c.deleted_at IS NULL)
		   AND NOT EXISTS (`+privateInvestigationSources+` AND private.conversation_id IS DISTINCT FROM $2)
		   AND ($3::integer = 0 OR (turn, investigation_id) > ($3, $4::uuid))
		 ORDER BY turn, investigation_id
		 LIMIT $5`, organization, id, after, afterID, limit+1)
	if err != nil {
		return conversation.TurnPage{}, fmt.Errorf("reading conversation turns: %w", err)
	}
	defer rows.Close()
	page := conversation.TurnPage{Turns: make([]conversation.Turn, 0, limit)}
	for rows.Next() {
		var turn conversation.Turn
		var status int16
		var claimed bool
		var concludedAt *time.Time
		if err := rows.Scan(&turn.InvestigationID, &turn.Ordinal, &status,
			&turn.StoppedBy, &turn.Error, &turn.CreatedAt, &concludedAt, &claimed); err != nil {
			return conversation.TurnPage{}, fmt.Errorf("scanning conversation turn: %w", err)
		}
		turn.Status = investigation.Status(status).PublicStatus(claimed)
		if concludedAt != nil {
			turn.ConcludedAt = *concludedAt
		}
		page.Turns = append(page.Turns, turn)
	}
	if err := rows.Err(); err != nil {
		return conversation.TurnPage{}, fmt.Errorf("reading conversation turns: %w", err)
	}
	if len(page.Turns) > limit {
		page.Turns = page.Turns[:limit]
		last := page.Turns[limit-1]
		page.Next = encodeSortCursor(scope, strconv.Itoa(last.Ordinal), last.InvestigationID)
	}
	return page, nil
}
