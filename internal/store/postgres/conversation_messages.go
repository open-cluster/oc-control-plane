package storage

import (
	"context"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"github.com/open-cluster/oc-control-plane/internal/store/postgres/dbgen"

	"github.com/open-cluster/oc-control-plane/internal/conversation"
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
	pool, err := p.poolAfterOrganizationValidation(org)
	if err != nil {
		return conversation.MessagePage{}, err
	}
	limit = pageLimit(limit)
	rows, err := pool.Query(ctx, `
		SELECT m.sequence, m.role, m.author_id, m.author_name, m.text, m.source_reference,
		       m.created_at, m.window_from, m.window_until, coalesce(m.steering_execution_id, e.execution_id),
		       CASE WHEN m.steering_execution_id IS NULL THEN ''
		            WHEN m.steering_applied THEN 'applied'
		            WHEN e.status IN ('queued', 'running', 'needs_input') THEN 'accepted'
		            ELSE 'unapplied' END
		  FROM conversation_message m
		  JOIN conversation c USING (org_id, conversation_id)
		  LEFT JOIN investigation i ON i.org_id = m.org_id AND i.investigation_id = m.investigation_id
		  LEFT JOIN agent_execution e ON e.org_id = m.org_id AND e.conversation_id = m.conversation_id
		    AND ((m.steering_execution_id IS NULL AND e.message_sequence = m.sequence AND m.role = 1)
		         OR e.execution_id = m.steering_execution_id)
		 WHERE m.org_id = $1 AND m.conversation_id = $2
		   AND c.source = 'web' AND c.deleted_at IS NULL AND m.sequence > $3
		   AND (m.investigation_id IS NULL OR `+webInvestigationSource+`)
		 ORDER BY m.sequence LIMIT $4`, org, id, after, limit+1)
	if err != nil {
		return conversation.MessagePage{}, fmt.Errorf("reading a Conversation's Messages: %w", err)
	}
	defer rows.Close()
	page := conversation.MessagePage{Messages: make([]conversation.Message, 0, limit+1)}
	for rows.Next() {
		var row dbgen.AcceptedConversationMessageRow
		var execution uuid.NullUUID
		var steeringStatus string
		if err := rows.Scan(&row.Sequence, &row.Role, &row.AuthorID, &row.AuthorName, &row.Text,
			&row.SourceReference, &row.CreatedAt, &row.WindowFrom, &row.WindowUntil, &execution, &steeringStatus); err != nil {
			return conversation.MessagePage{}, fmt.Errorf("scanning a Message: %w", err)
		}
		message := conversationMessageFromRow(row)
		message.ExecutionID = execution.UUID
		message.SteeringStatus = steeringStatus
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
