-- name: ReadAskUserCheckpoint :one
SELECT state FROM agent_checkpoint
 WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: ReadAgentPendingInput :one
SELECT pending_input FROM agent_execution
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: ParkAgentInput :exec
UPDATE agent_execution
SET pending_input = sqlc.arg(pending_input)::jsonb || jsonb_build_object('waitingSince', clock_timestamp())
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: AcknowledgeAgentInput :execrows
UPDATE agent_execution
SET pending_input = pending_input - ARRAY['answer', 'questions', 'replyId', 'toolCallId', 'iteration']
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id) AND pending_input ->> 'occurrenceId' = sqlc.arg(occurrence_id)::text
  AND pending_input ->> 'answerDigest' = sqlc.arg(answer_digest)::text AND pending_input ? 'answer';

-- name: LockChatInputOrganization :one
SELECT org_id FROM organization WHERE org_id = sqlc.arg(org_id) FOR KEY SHARE;

-- name: LockWebChatInput :one
SELECT e.status, e.pending_input FROM agent_execution e
JOIN conversation c USING (org_id, conversation_id)
JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
    AND m.sequence = e.message_sequence
WHERE e.org_id = sqlc.arg(org_id) AND e.conversation_id = sqlc.arg(conversation_id)::uuid AND e.execution_id = sqlc.arg(execution_id)
  AND c.source = 'web' AND c.deleted_at IS NULL AND m.role = sqlc.arg(role) AND m.author_id = sqlc.arg(author_id)
FOR UPDATE OF e;

-- name: LockAnsweringSessionExpiry :one
SELECT LEAST(expires_at, created_at + sqlc.arg(maximum_lifetime)::interval)::timestamptz AS expires_at
FROM session WHERE session_id = sqlc.arg(session_id) AND user_id = sqlc.arg(user_id) FOR SHARE;

-- name: CurrentDatabaseTime :one
SELECT clock_timestamp()::timestamptz AS checked_at;

-- name: ResumeAgentInput :exec
UPDATE agent_execution SET status = 'queued', pending_input = sqlc.arg(pending_input)::jsonb
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id);

-- name: SlackQuestionGrant :one
SELECT 'chat:write' = ANY(verification_grants) FROM integration
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id);

-- name: LockSlackChatInput :one
SELECT e.status, e.pending_input, clock_timestamp()::timestamptz AS checked_at
FROM agent_execution e JOIN conversation_message m
  ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id AND m.sequence = e.message_sequence
JOIN slack_reply r ON r.org_id = e.org_id AND r.execution_id = e.execution_id AND r.conversation_id = e.conversation_id
WHERE e.org_id = sqlc.arg(org_id) AND e.conversation_id = sqlc.arg(conversation_id)::uuid AND e.execution_id = sqlc.arg(execution_id)
  AND m.role = sqlc.arg(role) AND m.author_id = sqlc.arg(author_id) AND r.stream_ts = sqlc.arg(stream_ts)
FOR UPDATE OF e;

-- name: SlackQuestionCredential :one
SELECT credential_sealed FROM integration WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id);
