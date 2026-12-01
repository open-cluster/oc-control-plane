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

-- name: OpenConversation :one
INSERT INTO conversation (
    conversation_id, org_id, incident_id, source, title, created_by, custom_title
) VALUES (
    sqlc.arg(conversation_id), sqlc.arg(org_id), sqlc.narg(incident_id),
    sqlc.arg(source), sqlc.arg(title), sqlc.arg(created_by), sqlc.arg(title) <> ''
)
RETURNING conversation_id, incident_id, source, title, created_by, created_at, last_activity_at;

-- name: WebConversation :one
SELECT conversation_id, incident_id, source, title, created_by, created_at, last_activity_at
FROM conversation
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web'
  AND deleted_at IS NULL;

-- name: LockConversation :one
SELECT 1
FROM conversation
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)
  AND deleted_at IS NULL
FOR NO KEY UPDATE;

-- name: LockWebConversation :one
SELECT 1
FROM conversation
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web'
  AND deleted_at IS NULL
FOR NO KEY UPDATE;

-- name: ListRevocableConversationExecutions :many
SELECT execution_id
FROM agent_execution
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)::uuid
  AND status IN ('queued', 'running', 'needs_input')
ORDER BY message_sequence;

-- name: DeleteConversationCheckpoints :exec
DELETE FROM agent_checkpoint
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)::uuid;

-- name: ClearConversationPendingInput :exec
UPDATE agent_execution
SET pending_input = NULL
WHERE org_id = sqlc.arg(org_id)
  AND conversation_id = sqlc.arg(conversation_id)::uuid
  AND pending_input IS NOT NULL;

-- name: RedactConversationMessages :exec
UPDATE conversation_message
SET text = '', author_id = '', author_name = '', source_reference = '', client_message_id = NULL
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: SoftDeleteConversation :exec
UPDATE conversation
SET deleted_at = now(), title = '', created_by = ''
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: ChatFallbackMessage :one
SELECT m.text
FROM conversation c
JOIN conversation_message m USING (org_id, conversation_id)
WHERE c.org_id = sqlc.arg(org_id)
  AND c.conversation_id = sqlc.arg(conversation_id)
  AND c.source = 'web'
  AND NOT c.custom_title AND c.title = ''
  AND m.sequence = sqlc.arg(message_sequence)
  AND NOT EXISTS (
      SELECT 1
      FROM agent_execution e
      WHERE e.org_id = sqlc.arg(org_id)
        AND e.conversation_id = sqlc.arg(conversation_id)
        AND e.message_sequence < sqlc.arg(message_sequence) AND e.status = 'completed'
  );

-- name: WriteChatFallbackTitle :exec
UPDATE conversation
SET title = sqlc.arg(title)
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: InsertConversationMessage :one
INSERT INTO conversation_message (
    conversation_id, org_id, sequence, role, author_id, author_name, text,
    window_from, window_until, client_message_id, provider_message_id
)
SELECT sqlc.arg(conversation_id)::uuid, sqlc.arg(org_id)::uuid,
       coalesce((SELECT max(existing.sequence)
           FROM conversation_message existing
           WHERE existing.org_id = sqlc.arg(org_id)::uuid
             AND existing.conversation_id = sqlc.arg(conversation_id)::uuid), 0) + 1,
       sqlc.arg(role)::smallint, sqlc.arg(author_id)::text, sqlc.arg(author_name)::text, sqlc.arg(text)::text,
       sqlc.arg(window_from)::timestamptz, sqlc.arg(window_until)::timestamptz,
       sqlc.narg(client_message_id)::uuid, sqlc.arg(provider_message_id)::text
RETURNING sequence, role, author_id, author_name, text, source_reference,
          investigation_id, created_at, window_from, window_until;

-- name: TouchConversation :exec
UPDATE conversation
SET last_activity_at = now()
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: AcceptedConversationMessage :one
SELECT sequence, role, author_id, author_name, text, source_reference,
       investigation_id, created_at, window_from, window_until
FROM conversation_message
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND sequence = sqlc.arg(message_sequence);

-- name: LockWebChatAdmission :one
SELECT now()::timestamptz AS admitted_at, legacy_history
FROM conversation
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web' AND deleted_at IS NULL
FOR UPDATE;
