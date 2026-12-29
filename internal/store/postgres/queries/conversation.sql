-- name: LockChatTitleInput :one
SELECT m.text, m.author_id, c.title
FROM conversation c
JOIN conversation_message m USING (org_id, conversation_id)
WHERE c.org_id = sqlc.arg(org_id)
  AND c.conversation_id = sqlc.arg(conversation_id)
  AND c.source = 'web'
  AND c.deleted_at IS NULL
  AND NOT c.custom_title
  AND m.sequence = 1 AND m.role = 1
FOR NO KEY UPDATE OF c;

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
    conversation_id, org_id, incident_id, source, title, created_by, custom_title, project_id
) VALUES (
    sqlc.arg(conversation_id), sqlc.arg(org_id), sqlc.narg(incident_id),
    sqlc.arg(source), sqlc.arg(title), sqlc.arg(created_by), sqlc.arg(title) <> '', sqlc.narg(project_id)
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
SET openui_lang = NULL, text = '', author_id = '', author_name = '', source_reference = '', client_message_id = NULL
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: SoftDeleteConversation :exec
UPDATE conversation
SET deleted_at = now(), title = '', created_by = '', project_id = NULL
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: InsertConversationMessage :one
INSERT INTO conversation_message (
    conversation_id, org_id, sequence, role, author_id, author_name, text,
    window_from, window_until, client_message_id, provider_message_id, openui_lang
)
SELECT sqlc.arg(conversation_id)::uuid, sqlc.arg(org_id)::uuid,
       coalesce((SELECT max(existing.sequence)
           FROM conversation_message existing
           WHERE existing.org_id = sqlc.arg(org_id)::uuid
             AND existing.conversation_id = sqlc.arg(conversation_id)::uuid), 0) + 1,
       sqlc.arg(role)::smallint, sqlc.arg(author_id)::text, sqlc.arg(author_name)::text, sqlc.arg(text)::text,
       sqlc.arg(window_from)::timestamptz, sqlc.arg(window_until)::timestamptz,
       sqlc.narg(client_message_id)::uuid, sqlc.arg(provider_message_id)::text, nullif(sqlc.arg(openui_lang)::text, '')
RETURNING sequence, role, author_id, author_name, text, source_reference,
          created_at, window_from, window_until;

-- name: TouchConversation :exec
UPDATE conversation
SET last_activity_at = now()
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);

-- name: AcceptedConversationMessage :one
SELECT sequence, role, author_id, author_name, text, source_reference,
       created_at, window_from, window_until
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

-- name: InterruptedConversationInputs :many
WITH last_reply AS (
    SELECT coalesce((
        SELECT latest.message_sequence FROM agent_execution latest
        WHERE latest.org_id = sqlc.arg(org_id) AND latest.conversation_id = sqlc.arg(conversation_id)
          AND latest.status = 'completed' AND latest.message_sequence < sqlc.arg(message_sequence)
        ORDER BY latest.message_sequence DESC LIMIT 1
    ), 0)::bigint AS sequence
)
SELECT m.sequence, m.text, e.status, m.provider_message_id,
       (e.status = 'completed')::boolean AS unapplied_steering,
       coalesce(CASE WHEN person.disabled_at IS NULL THEN membership.role END, '')::text AS author_role
FROM agent_execution e
JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
    AND (m.sequence = e.message_sequence OR m.steering_execution_id = e.execution_id)
CROSS JOIN last_reply
LEFT JOIN organization_membership membership ON membership.org_id = m.org_id
                                             AND membership.user_id::text = m.author_id
LEFT JOIN app_user person ON person.user_id = membership.user_id
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND m.role = sqlc.arg(user_role)
  AND m.sequence > sqlc.arg(after_sequence)::bigint
  AND e.message_sequence < sqlc.arg(message_sequence)
  AND (e.message_sequence > last_reply.sequence AND e.status IN ('failed', 'cancelled')
       OR e.message_sequence = last_reply.sequence AND e.status = 'completed'
          AND m.steering_execution_id IS NOT NULL AND NOT m.steering_applied)
ORDER BY m.sequence LIMIT sqlc.arg(page_size);

-- name: ChatExecutionReplyWindow :one
SELECT window_from, window_until
FROM conversation_message
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND sequence = sqlc.arg(message_sequence);

-- name: LockChatSteering :one
WITH target AS MATERIALIZED (
    SELECT m.window_from, m.window_until, e.status, e.lease_expires_at
    FROM agent_execution e
    JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
                               AND m.sequence = e.message_sequence
    WHERE e.org_id = sqlc.arg(org_id) AND e.conversation_id = sqlc.arg(conversation_id)
      AND e.execution_id = sqlc.arg(execution_id)
    FOR UPDATE OF e
)
SELECT window_from, window_until,
       coalesce(status = 'running' AND lease_expires_at > clock_timestamp(), false)::boolean AS accepting,
       (status IN ('completed', 'cancelled', 'failed')) AS terminal
FROM target;

-- name: FindChatSteering :one
SELECT sequence, steering_applied,
       coalesce(steering_execution_id = sqlc.arg(execution_id)::uuid AND
       author_id = sqlc.arg(author_id)::text AND text = sqlc.arg(message_text)::text
       AND ARRAY(SELECT a.attachment_id FROM attachment a
                 WHERE a.org_id = m.org_id AND a.conversation_id = m.conversation_id
                   AND a.message_sequence = m.sequence ORDER BY a.position)
           = coalesce(sqlc.arg(attachment_ids)::uuid[], '{}'::uuid[]), false)::boolean AS matches
FROM conversation_message m
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND m.client_message_id = sqlc.arg(client_message_id)::uuid;

-- name: AttachChatSteering :exec
UPDATE conversation_message SET steering_execution_id = sqlc.arg(execution_id)::uuid
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND sequence = sqlc.arg(message_sequence);

-- name: ChatSteeringInput :many
SELECT m.sequence, m.text,
       coalesce(CASE WHEN person.disabled_at IS NULL THEN membership.role END, '')::text AS author_role
FROM conversation_message m
LEFT JOIN organization_membership membership ON membership.org_id = m.org_id
                                             AND membership.user_id::text = m.author_id
LEFT JOIN app_user person ON person.user_id = membership.user_id
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND m.steering_execution_id = sqlc.arg(execution_id)
  AND m.sequence > sqlc.arg(after_sequence)
ORDER BY m.sequence LIMIT 32;

-- name: MarkChatSteeringApplied :exec
UPDATE conversation_message SET steering_applied = true
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND steering_execution_id = sqlc.arg(execution_id)
  AND sequence = ANY(sqlc.arg(sequences)::bigint[]) AND NOT steering_applied;

-- name: ListWebConversationMessages :many
SELECT m.sequence, m.role, m.author_id, m.author_name, m.text, m.source_reference,
       coalesce((SELECT jsonb_agg(jsonb_build_object('id', a.attachment_id, 'name', a.filename,
                      'mediaType', a.media_type, 'size', a.size_bytes) ORDER BY a.position)
                 FROM attachment a WHERE a.org_id = m.org_id AND a.conversation_id = m.conversation_id
                   AND a.message_sequence = m.sequence AND a.expires_at IS NULL), '[]'::jsonb)::jsonb AS attachments,
       m.created_at, m.window_from, m.window_until,
       coalesce(m.steering_execution_id, e.execution_id, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS execution_id,
       (CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
             THEN 'queued' ELSE coalesce(e.status, '') END)::text AS execution_status,
       coalesce(e.terminal_reason, '')::text AS execution_reason,
       coalesce(e.reply_format, '')::text AS reply_format, coalesce(m.openui_lang, '')::text AS openui_lang,
       (CASE WHEN m.steering_execution_id IS NULL THEN ''
             WHEN m.steering_applied THEN 'applied'
             WHEN e.status IN ('queued', 'running', 'needs_input') THEN 'accepted'
             ELSE 'unapplied' END)::text AS steering_status
FROM conversation_message m
JOIN conversation c USING (org_id, conversation_id)
LEFT JOIN investigation i ON i.org_id = m.org_id AND i.investigation_id = m.investigation_id
LEFT JOIN agent_execution e ON e.org_id = m.org_id AND e.conversation_id = m.conversation_id
  AND ((m.steering_execution_id IS NULL AND e.message_sequence = m.sequence AND m.role = 1)
       OR (m.role = 2 AND e.reply_message_sequence = m.sequence)
       OR e.execution_id = m.steering_execution_id)
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND c.source = 'web' AND c.deleted_at IS NULL AND m.sequence > sqlc.arg(after_sequence)::bigint
  AND (m.investigation_id IS NULL OR NOT EXISTS (
      SELECT 1
      FROM LATERAL (VALUES (i.org_id, i.conclusion))
          AS investigation_source(org_id, body)
      CROSS JOIN LATERAL (
          SELECT direct.conversation_id FROM (VALUES (i.conversation_id)) AS direct(conversation_id)
          UNION ALL
          SELECT related.conversation_id
          FROM jsonb_path_query(investigation_source.body, '$.**.investigationId') ref(value)
          JOIN investigation related ON related.org_id = investigation_source.org_id
            AND related.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
                THEN (ref.value #>> '{}')::uuid END
          UNION ALL
          SELECT coalesce(owner_execution.conversation_id, owner_investigation.conversation_id)
          FROM jsonb_path_query(investigation_source.body, '$.**.toolRunId') ref(value)
          JOIN investigation_tool_run cited_run ON cited_run.org_id = investigation_source.org_id
            AND cited_run.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
                THEN (ref.value #>> '{}')::uuid END
          LEFT JOIN agent_execution owner_execution ON owner_execution.org_id = cited_run.org_id
            AND owner_execution.execution_id = cited_run.execution_id
          LEFT JOIN investigation owner_investigation ON owner_investigation.org_id = cited_run.org_id
            AND owner_investigation.investigation_id = coalesce(cited_run.investigation_id, owner_execution.investigation_id)
      ) cited
      JOIN conversation private ON private.org_id = investigation_source.org_id
        AND private.conversation_id = cited.conversation_id
      WHERE private.source = 'slack'
  ))
ORDER BY m.sequence
LIMIT sqlc.arg(row_limit)::integer;

-- name: ConversationDetail :one
SELECT c.conversation_id, c.incident_id, c.source, c.title, c.created_by, c.created_at, c.last_activity_at,
       coalesce(p.pinned, false)::boolean AS pinned, coalesce(p.archived, false)::boolean AS archived,
       pr.project_id AS project_id
FROM conversation c
LEFT JOIN project pr ON pr.org_id = c.org_id AND pr.project_id = c.project_id
    AND (sqlc.arg(admin)::boolean OR pr.owner_id = sqlc.arg(user_id)::uuid OR EXISTS (
         SELECT 1 FROM project_member m WHERE m.org_id = c.org_id
            AND m.project_id = c.project_id AND m.user_id = sqlc.arg(user_id)))
LEFT JOIN conversation_preference p ON p.org_id = c.org_id AND p.conversation_id = c.conversation_id
    AND p.user_id = sqlc.arg(user_id)
WHERE c.org_id = sqlc.arg(org_id) AND c.source = 'web' AND c.deleted_at IS NULL
  AND c.conversation_id = sqlc.arg(conversation_id);

-- name: ListConversations :many
SELECT c.conversation_id, c.incident_id, c.source, c.title, c.created_by, c.created_at, c.last_activity_at,
       coalesce(p.pinned, false)::boolean AS pinned, coalesce(p.archived, false)::boolean AS archived,
       pr.project_id AS project_id
FROM conversation c
LEFT JOIN project pr ON pr.org_id = c.org_id AND pr.project_id = c.project_id
    AND (sqlc.arg(admin)::boolean OR pr.owner_id = sqlc.arg(user_id)::uuid OR EXISTS (
         SELECT 1 FROM project_member m WHERE m.org_id = c.org_id
            AND m.project_id = c.project_id AND m.user_id = sqlc.arg(user_id)))
LEFT JOIN conversation_preference p ON p.org_id = c.org_id AND p.conversation_id = c.conversation_id
    AND p.user_id = sqlc.arg(user_id)
WHERE c.org_id = sqlc.arg(org_id) AND c.source = 'web' AND c.deleted_at IS NULL
  AND (sqlc.narg(project_id)::uuid IS NULL OR pr.project_id = sqlc.narg(project_id))
  AND coalesce(p.archived, false) = sqlc.arg(archived)::boolean
  AND (sqlc.narg(pinned)::boolean IS NULL OR coalesce(p.pinned, false) = sqlc.narg(pinned))
  AND (sqlc.narg(incident_id)::uuid IS NULL OR c.incident_id = sqlc.narg(incident_id))
  AND (sqlc.arg(search)::text = '' OR strpos(lower(c.title), lower(sqlc.arg(search))) > 0)
  AND (sqlc.narg(after_time)::timestamptz IS NULL OR
       CASE WHEN sqlc.arg(descending)::boolean THEN
           (c.last_activity_at, c.conversation_id) < (sqlc.narg(after_time), sqlc.narg(after_id)::uuid)
       ELSE
           (c.last_activity_at, c.conversation_id) > (sqlc.narg(after_time), sqlc.narg(after_id)::uuid)
       END)
ORDER BY CASE WHEN sqlc.arg(descending) THEN c.last_activity_at END DESC,
         CASE WHEN sqlc.arg(descending) THEN c.conversation_id END DESC,
         c.last_activity_at, c.conversation_id
LIMIT sqlc.arg(page_size);

-- name: LockConversationProject :one
SELECT project_id FROM conversation
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web' AND deleted_at IS NULL FOR NO KEY UPDATE;

-- name: AssignConversationProject :exec
UPDATE conversation SET project_id = sqlc.narg(project_id)
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web' AND deleted_at IS NULL;
