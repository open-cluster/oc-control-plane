-- name: SaveAgentCheckpoint :execrows
INSERT INTO agent_checkpoint AS c (org_id, session_id, writer_execution_id, conversation_id, state)
VALUES (sqlc.arg(org_id), sqlc.arg(session_id), sqlc.arg(execution_id)::uuid, sqlc.narg(conversation_id), sqlc.arg(state)::jsonb)
ON CONFLICT (org_id, session_id, committed)
DO UPDATE SET state = excluded.state
 WHERE c.writer_execution_id = excluded.writer_execution_id;

-- name: RestoreAgentCheckpoint :one
SELECT state, writer_execution_id FROM agent_checkpoint
 WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id)
   AND (writer_execution_id = sqlc.arg(execution_id)::uuid OR (writer_execution_id IS NULL AND conversation_id = sqlc.narg(conversation_id)))
 ORDER BY writer_execution_id NULLS LAST LIMIT 1;

-- name: DeleteAgentSessionCheckpoint :exec
DELETE FROM agent_checkpoint WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: DeletePreviousConversationCheckpoint :exec
DELETE FROM agent_checkpoint previous WHERE previous.org_id = sqlc.arg(org_id)::uuid AND previous.conversation_id = sqlc.arg(conversation_id)::uuid
  AND previous.writer_execution_id IS NULL AND EXISTS (
      SELECT 1 FROM agent_checkpoint next WHERE next.org_id = sqlc.arg(org_id)::uuid AND next.session_id = sqlc.arg(session_id) AND next.writer_execution_id = sqlc.arg(execution_id)::uuid);

-- name: PromoteConversationCheckpoint :exec
UPDATE agent_checkpoint SET writer_execution_id = NULL, committed = true
WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: DeleteExecutionCheckpoint :exec
DELETE FROM agent_checkpoint WHERE org_id = sqlc.arg(org_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: InvestigationToolScope :one
SELECT window_from, window_until, automatic_incident, requested_by
FROM investigation WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id);

-- name: ConversationToolScope :one
SELECT m.author_id, m.provider_message_id, m.window_from, m.window_until FROM conversation_message m
  JOIN conversation c USING (org_id, conversation_id)
 WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id) AND m.sequence = sqlc.arg(message_sequence) AND m.role = sqlc.arg(role)
   AND c.deleted_at IS NULL AND NOT c.legacy_history;

-- name: LockAgentToolMembership :one
SELECT membership.role FROM organization_membership membership
  JOIN app_user person ON person.user_id = membership.user_id
 WHERE membership.org_id = sqlc.arg(org_id) AND membership.user_id = sqlc.arg(user_id) AND person.disabled_at IS NULL
   FOR SHARE OF membership, person;

-- name: LockToolSourceIntegrations :one
SELECT count(*) FROM (
    SELECT integration_id FROM integration
     WHERE org_id = sqlc.arg(org_id)::uuid AND integration_id IN (sqlc.arg(integration_id)::uuid, sqlc.arg(origin_integration_id)::uuid)
     ORDER BY integration_id FOR UPDATE
) sources;

-- name: BeginAgentToolRun :exec
INSERT INTO investigation_tool_run
    (org_id, tool_run_id, execution_id, integration_id, tool, purpose,
     arguments, window_from, window_until, started_at)
VALUES (sqlc.arg(org_id), sqlc.arg(tool_run_id), sqlc.arg(execution_id)::uuid, sqlc.narg(integration_id), sqlc.arg(tool), sqlc.arg(purpose), sqlc.arg(arguments), sqlc.arg(window_from), sqlc.arg(window_until), clock_timestamp());

-- name: CompleteAgentToolRun :execrows
UPDATE investigation_tool_run
   SET outcome = sqlc.arg(outcome)::smallint, truncated = sqlc.arg(truncated), summary = sqlc.arg(summary), sources = sqlc.arg(sources), error = sqlc.arg(error),
       finished_at = greatest(clock_timestamp(), started_at), observation_text = sqlc.narg(observation_text),
       model_clipped = sqlc.arg(model_clipped), window_applied = sqlc.narg(window_applied)::boolean,
       window_from = CASE WHEN sqlc.narg(window_applied)::boolean THEN sqlc.arg(window_from) ELSE window_from END,
       window_until = CASE WHEN sqlc.narg(window_applied)::boolean THEN sqlc.arg(window_until) ELSE window_until END
 WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id)::uuid AND tool_run_id = sqlc.arg(tool_run_id) AND outcome IS NULL;

-- name: InterruptAgentToolRuns :exec
WITH interrupted AS (
    UPDATE investigation_tool_run active SET outcome = sqlc.arg(failed_outcome)::smallint, finished_at = clock_timestamp(),
           error = sqlc.arg(error)::text
     WHERE active.org_id = sqlc.arg(org_id)::uuid AND active.execution_id = sqlc.arg(execution_id)::uuid AND active.outcome IS NULL
)
UPDATE relay_job job
   SET status = CASE WHEN job.status = sqlc.arg(pending_status)::smallint THEN sqlc.arg(cancelled_status)::smallint ELSE job.status END,
       terminal_at = CASE WHEN job.status = sqlc.arg(pending_status)::smallint THEN now() ELSE job.terminal_at END,
       cancel_requested_at = coalesce(job.cancel_requested_at, now())
  FROM investigation_tool_run run
 WHERE job.org_id = sqlc.arg(org_id)::uuid AND run.org_id = job.org_id AND run.tool_run_id = job.tool_run_id
   AND run.execution_id = sqlc.arg(execution_id)::uuid AND job.status IN (sqlc.arg(pending_status)::smallint, sqlc.arg(leased_status)::smallint);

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

-- name: UpdateChatDraft :exec
UPDATE agent_execution
SET draft_text = nullif(sqlc.arg(draft_text)::text, '')
WHERE org_id = sqlc.arg(org_id) AND execution_id = sqlc.arg(execution_id)
  AND draft_text IS DISTINCT FROM nullif(sqlc.arg(draft_text)::text, '');

-- name: QueueInvestigationExecution :one
INSERT INTO agent_execution (org_id, execution_id, investigation_id)
VALUES (sqlc.arg(org_id), gen_random_uuid(), sqlc.arg(investigation_id)::uuid)
RETURNING execution_id;

-- name: ChatExecutionReplyWindow :one
SELECT window_from, window_until
FROM conversation_message
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND sequence = sqlc.arg(message_sequence);

-- name: FinishAgentInvestigation :execrows
UPDATE investigation
SET status = sqlc.arg(status), conclusion = sqlc.arg(conclusion),
    error = sqlc.arg(error), concluded_at = now(),
    spend_input_tokens = sqlc.arg(input_tokens), spend_output_tokens = sqlc.arg(output_tokens)
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)
  AND status = sqlc.arg(running_status)::smallint;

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
