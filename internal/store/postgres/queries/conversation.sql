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
SELECT now()::timestamptz AS admitted_at
FROM conversation
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web' AND deleted_at IS NULL
FOR UPDATE;

-- name: ConversationOrigin :one
SELECT c.source, i.integration_id,
coalesce(s.channel_id, '')::text AS channel, coalesce(s.thread_ts, '')::text AS thread
FROM conversation c
LEFT JOIN slack_conversation s ON s.org_id = c.org_id AND s.conversation_id = c.conversation_id
LEFT JOIN integration i ON i.org_id = c.org_id AND i.integration_id = s.integration_id AND i.provider = 'slack'
    AND NOT i.disconnected AND i.verification_status = 'verified' AND i.verified_at IS NOT NULL
    AND EXISTS (SELECT 1 FROM integration_installation installed
                 WHERE installed.org_id = i.org_id AND installed.integration_id = i.integration_id
                   AND installed.provider = i.provider)
WHERE c.org_id = sqlc.arg(org_id) AND c.conversation_id = sqlc.arg(conversation_id) AND c.deleted_at IS NULL;

-- name: ConversationAgentInput :one
SELECT m.text, m.author_id, c.source, CASE WHEN i.incident_id IS NULL OR c.source <> 'web' THEN '' ELSE jsonb_build_object(
       'title', left(i.title, 512), 'firstSeenAt', i.first_seen_at,
       'lastSeenAt', i.last_seen_at, 'resolvedAt', i.resolved_at)::text END::text AS incident_summary
  FROM conversation_message m
  JOIN conversation c USING (org_id, conversation_id)
  LEFT JOIN incident i ON i.org_id = c.org_id AND i.incident_id = c.incident_id
 WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id) AND m.sequence = sqlc.arg(message_sequence);

-- name: ChatExecutionReplyWindow :one
SELECT window_from, window_until
FROM conversation_message
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND sequence = sqlc.arg(message_sequence);
