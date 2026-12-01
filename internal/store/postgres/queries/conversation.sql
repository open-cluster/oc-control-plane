-- name: ChatTitleIsCurrent :one
SELECT EXISTS (
    SELECT 1
    FROM conversation
    WHERE org_id = sqlc.arg(org_id)
      AND conversation_id = sqlc.arg(conversation_id)
      AND source = 'web'
      AND deleted_at IS NULL
      AND NOT custom_title
      AND title = sqlc.arg(fallback)
);

-- name: SetAutomaticChatTitle :exec
UPDATE conversation
SET title = sqlc.arg(title)
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web'
  AND deleted_at IS NULL
  AND NOT custom_title
  AND title = sqlc.arg(fallback);

-- name: RenameConversation :one
UPDATE conversation
SET title = sqlc.arg(title), custom_title = true
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web'
  AND deleted_at IS NULL
RETURNING conversation_id, incident_id, source, title, created_by, created_at, last_activity_at;
