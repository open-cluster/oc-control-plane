-- name: AgentExecutionOwner :one
SELECT conversation_id, investigation_id FROM agent_execution
    WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: EndAgentLease :exec
UPDATE agent_execution SET status = sqlc.arg(status)::text, lease_token = NULL, lease_expires_at = NULL, draft_text = NULL,
       reply_message_sequence = nullif(sqlc.arg(reply_sequence)::bigint, 0),
       pending_input = CASE
           WHEN sqlc.arg(status)::text = 'cancelled' OR (sqlc.arg(status)::text = 'failed' AND NOT coalesce(pending_input ? 'answerDigest', false)) THEN NULL
           WHEN sqlc.arg(status)::text IN ('failed', 'completed') THEN pending_input - ARRAY['answer', 'questions', 'replyId', 'toolCallId', 'iteration', 'parkedMicros']
           ELSE pending_input END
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
    UPDATE agent_execution execution SET status = 'cancelled', lease_token = NULL, lease_expires_at = NULL, draft_text = NULL, pending_input = NULL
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

-- name: UpdateChatDraft :exec
WITH changed AS (
    UPDATE agent_execution
    SET draft_text = nullif(sqlc.arg(draft_text)::text, '')
    WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id)
      AND draft_text IS DISTINCT FROM nullif(sqlc.arg(draft_text)::text, '')
    RETURNING 1
)
SELECT pg_notify('oc_chat_snapshot', sqlc.arg(snapshot_key)::text) FROM changed;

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
