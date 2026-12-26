-- name: AgentExecutionOwner :one
SELECT conversation_id, investigation_id FROM agent_execution
    WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: EndAgentLease :exec
UPDATE agent_execution SET status = sqlc.arg(status)::text, lease_token = NULL, lease_expires_at = NULL,
       terminal_reason = sqlc.arg(terminal_reason)::text,
       chat_input_tokens = CASE WHEN conversation_id IS NOT NULL THEN sqlc.arg(input_tokens)::bigint END,
       chat_output_tokens = CASE WHEN conversation_id IS NOT NULL THEN sqlc.arg(output_tokens)::bigint END,
       reply_message_sequence = nullif(sqlc.arg(reply_sequence)::bigint, 0),
       pending_input = CASE
           WHEN sqlc.arg(status)::text = 'cancelled' OR (sqlc.arg(status)::text = 'failed' AND NOT coalesce(pending_input ? 'answerDigest', false)) THEN NULL
           WHEN sqlc.arg(status)::text IN ('failed', 'completed') THEN pending_input - ARRAY['answer', 'questions', 'replyId', 'toolCallId', 'iteration', 'parkedMicros']
           ELSE pending_input END
 WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: RetryAttachmentRead :exec
UPDATE agent_execution
SET status = 'queued', lease_token = NULL, lease_expires_at = NULL,
    attachment_failures = attachment_failures + 1,
    retry_at = clock_timestamp() + sqlc.arg(delay)::text::interval
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: LockCurrentExecutionLease :one
WITH owned AS MATERIALIZED (
    SELECT lease_expires_at, conversation_id, investigation_id, coalesce(message_sequence, 0) AS message_sequence
     FROM agent_execution
     WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id) AND status = 'running' AND lease_token = sqlc.arg(lease_token)::uuid
     FOR UPDATE)
SELECT lease_expires_at, conversation_id, investigation_id, message_sequence
  FROM owned
 WHERE isfinite(lease_expires_at) AND lease_expires_at > clock_timestamp();

-- name: AgentLeaseIsCurrent :one
SELECT sqlc.arg(expires_at)::timestamptz > clock_timestamp();

-- name: RenewAgentLease :exec
UPDATE agent_execution SET lease_expires_at = clock_timestamp() + sqlc.arg(lease_duration)::text::interval
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: RevokeAgentExecution :one
WITH revoked AS (
    UPDATE agent_execution execution SET status = 'cancelled', lease_token = NULL, lease_expires_at = NULL, pending_input = NULL
     WHERE execution.org_id = sqlc.arg(org_id)::uuid AND ((execution.conversation_id = sqlc.narg(conversation_id)::uuid AND execution.execution_id = sqlc.narg(execution_id)::uuid) OR execution.investigation_id = sqlc.narg(investigation_id)::uuid)
       AND execution.status IN ('queued', 'running', 'needs_input')
     RETURNING execution.execution_id
), discarded AS (
    DELETE FROM agent_checkpoint c USING revoked r
     WHERE c.org_id = sqlc.arg(org_id)::uuid AND c.writer_execution_id = r.execution_id
)
SELECT coalesce((SELECT r.execution_id FROM revoked r), '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS revoked_id,
       EXISTS (SELECT 1 FROM revoked) AS revoked,
       EXISTS (SELECT 1 FROM agent_execution e WHERE e.org_id = sqlc.arg(org_id)::uuid
    AND ((e.conversation_id = sqlc.narg(conversation_id)::uuid AND e.execution_id = sqlc.narg(execution_id)::uuid) OR e.investigation_id = sqlc.narg(investigation_id)::uuid)) AS found;

-- name: QueueInvestigationExecution :one
INSERT INTO agent_execution (org_id, execution_id, investigation_id)
VALUES (sqlc.arg(org_id), gen_random_uuid(), sqlc.arg(investigation_id)::uuid)
RETURNING execution_id;

-- name: LockOrganizationAdmissions :exec
SELECT pg_advisory_xact_lock(hashtextextended(sqlc.arg(org_id)::uuid::text, 0));

-- name: CountQueuedConversationExecutions :one
SELECT count(*)
FROM agent_execution
WHERE org_id = sqlc.arg(org_id) AND status = 'queued' AND conversation_id IS NOT NULL;

-- name: QueueChatExecution :one
INSERT INTO agent_execution (org_id, execution_id, conversation_id, message_sequence)
VALUES (sqlc.arg(org_id), sqlc.arg(execution_id), sqlc.arg(conversation_id)::uuid,
        sqlc.arg(message_sequence)::bigint)
RETURNING execution_id, status;

-- name: QueueSlackReply :exec
INSERT INTO slack_reply (org_id, reply_id, execution_id, conversation_id, updated_at)
VALUES (sqlc.arg(org_id), sqlc.arg(reply_id), sqlc.arg(reply_id), sqlc.arg(conversation_id), now());
-- name: AcceptedChatExecution :one
SELECT e.execution_id, e.conversation_id, e.investigation_id,
       coalesce(e.message_sequence, 0)::bigint AS message_sequence, e.status, e.lease_token,
       e.lease_expires_at, e.started_at, coalesce(e.reply_message_sequence, 0)::bigint AS reply_message_sequence,
       e.pending_input,
       m.author_id = sqlc.arg(author_id) AND m.text = sqlc.arg(message_text)
       AND ARRAY(SELECT a.attachment_id FROM attachment a
                 WHERE a.org_id = m.org_id AND a.conversation_id = m.conversation_id
                   AND a.message_sequence = m.sequence ORDER BY a.position)
           = coalesce(sqlc.arg(attachment_ids)::uuid[], '{}'::uuid[])
       AND m.window_from = coalesce(sqlc.narg(window_from)::timestamptz, m.created_at - sqlc.arg(window_lead)::text::interval)
       AND m.window_until = coalesce(sqlc.narg(window_until)::timestamptz, m.created_at) AS identical
FROM conversation_message m
JOIN agent_execution e USING (org_id, conversation_id)
WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id)
  AND m.client_message_id = sqlc.arg(client_message_id)::uuid
  AND e.message_sequence = m.sequence;

-- name: NextAgentExecutionCandidate :one
WITH chat AS MATERIALIZED (
    SELECT e.org_id, e.execution_id, e.created_at
    FROM agent_execution e
    JOIN conversation c ON c.org_id = e.org_id AND c.conversation_id = e.conversation_id
    WHERE c.deleted_at IS NULL AND e.status IN ('queued', 'running')
      AND (e.retry_at IS NULL OR e.retry_at <= statement_timestamp())
      AND (e.status = 'queued' OR (e.status = 'running' AND e.lease_expires_at <= clock_timestamp()))
      AND NOT EXISTS (
          SELECT 1 FROM agent_execution head
          WHERE head.org_id = e.org_id AND head.conversation_id = e.conversation_id
            AND head.message_sequence < e.message_sequence AND head.status IN ('queued', 'running', 'needs_input')
      )
    ORDER BY e.created_at, e.execution_id LIMIT 1 FOR NO KEY UPDATE OF c SKIP LOCKED
), investigation_work AS MATERIALIZED (
    SELECT e.org_id, e.execution_id, e.created_at
    FROM agent_execution e
    JOIN investigation i ON i.org_id = e.org_id AND i.investigation_id = e.investigation_id
    WHERE e.status IN ('queued', 'running')
      AND (e.status = 'queued' OR (e.status = 'running' AND e.lease_expires_at <= clock_timestamp()))
      AND NOT EXISTS (
          SELECT 1 FROM agent_execution head
          WHERE head.org_id = e.org_id AND head.conversation_id = e.conversation_id
            AND head.message_sequence < e.message_sequence AND head.status IN ('queued', 'running', 'needs_input')
      )
    ORDER BY e.created_at, e.execution_id LIMIT 1 FOR NO KEY UPDATE OF i SKIP LOCKED
)
SELECT org_id, execution_id
FROM (SELECT * FROM chat UNION ALL SELECT * FROM investigation_work) AS candidates
ORDER BY created_at, execution_id LIMIT 1;

-- name: ClaimEligibleAgentExecution :one
UPDATE agent_execution AS e
SET status = 'running',
    retry_at = NULL,
    allowance_seconds = coalesce(e.allowance_seconds, CASE WHEN e.investigation_id IS NULL
        THEN sqlc.arg(chat_seconds)::integer ELSE sqlc.arg(investigation_seconds)::integer END),
    max_iterations = coalesce(e.max_iterations, CASE WHEN e.investigation_id IS NULL
        THEN sqlc.arg(chat_iterations)::integer ELSE sqlc.arg(investigation_iterations)::integer END),
    lease_token = sqlc.arg(lease_token)::uuid,
    lease_expires_at = clock_timestamp() + sqlc.arg(lease_duration)::text::interval,
    started_at = coalesce(e.started_at, clock_timestamp())
WHERE e.org_id = sqlc.arg(org_id) AND e.execution_id = sqlc.arg(execution_id)
  AND (e.retry_at IS NULL OR e.retry_at <= clock_timestamp())
  AND (e.status = 'queued' OR (e.status = 'running' AND e.lease_expires_at <= clock_timestamp()))
  AND NOT EXISTS (
      SELECT 1 FROM agent_execution head
      WHERE head.org_id = e.org_id AND head.conversation_id = e.conversation_id
        AND head.message_sequence < e.message_sequence AND head.status IN ('queued', 'running', 'needs_input')
  )
RETURNING e.execution_id, e.conversation_id, e.investigation_id,
       coalesce(e.message_sequence, 0)::bigint AS message_sequence, e.status, e.lease_token,
       e.lease_expires_at, e.started_at, coalesce(e.reply_message_sequence, 0)::bigint AS reply_message_sequence,
       e.pending_input, (CASE WHEN isfinite(e.created_at) THEN e.created_at END)::timestamptz AS queued_at,
       e.attachment_failures, e.allowance_seconds::integer AS budget_seconds,
       e.max_iterations::integer AS iterations, EXISTS (
    SELECT 1 FROM conversation c
    WHERE c.org_id = e.org_id AND c.conversation_id = e.conversation_id AND c.source = 'slack'
) AS slack_chat;
