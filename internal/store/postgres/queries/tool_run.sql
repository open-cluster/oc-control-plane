-- name: InvestigationToolScope :one
SELECT window_from, window_until, automatic_incident, requested_by
FROM investigation WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id);

-- name: ConversationToolScope :one
SELECT m.author_id, m.provider_message_id, m.window_from, m.window_until FROM conversation_message m
  JOIN conversation c USING (org_id, conversation_id)
 WHERE m.org_id = sqlc.arg(org_id) AND m.conversation_id = sqlc.arg(conversation_id) AND m.sequence = sqlc.arg(message_sequence) AND m.role = sqlc.arg(role)
   AND c.deleted_at IS NULL;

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
-- name: AgentConclusionEvidenceMissing :one
SELECT EXISTS (
    SELECT 1
    FROM ROWS FROM (
        unnest(sqlc.arg(tool_run_ids)::uuid[]), unnest(sqlc.arg(success_required)::boolean[])
    ) AS ref(tool_run_id, require_success)
    WHERE NOT EXISTS (
        SELECT 1 FROM investigation_tool_run r
        WHERE r.org_id = sqlc.arg(org_id) AND r.tool_run_id = ref.tool_run_id
          AND r.execution_id = sqlc.arg(execution_id)::uuid
          AND r.outcome IS NOT NULL AND (NOT ref.require_success OR r.outcome = sqlc.arg(success_outcome)::smallint)
    )
);
