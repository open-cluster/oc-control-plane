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

-- name: InterruptAgentToolRuns :one
WITH interrupted AS (
    UPDATE investigation_tool_run active SET outcome = sqlc.arg(failed_outcome)::smallint, finished_at = clock_timestamp(),
           error = sqlc.arg(error)::text
     WHERE active.org_id = sqlc.arg(org_id)::uuid AND active.execution_id = sqlc.arg(execution_id)::uuid AND active.outcome IS NULL
     RETURNING 1
), jobs AS (
UPDATE relay_job job
   SET status = CASE WHEN job.status = sqlc.arg(pending_status)::smallint THEN sqlc.arg(cancelled_status)::smallint ELSE job.status END,
       terminal_at = CASE WHEN job.status = sqlc.arg(pending_status)::smallint THEN now() ELSE job.terminal_at END,
       cancel_requested_at = coalesce(job.cancel_requested_at, now())
  FROM investigation_tool_run run
 WHERE job.org_id = sqlc.arg(org_id)::uuid AND run.org_id = job.org_id AND run.tool_run_id = job.tool_run_id
   AND run.execution_id = sqlc.arg(execution_id)::uuid AND job.status IN (sqlc.arg(pending_status)::smallint, sqlc.arg(leased_status)::smallint)
)
SELECT count(*) FROM interrupted;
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

-- name: ListCompletedInvestigationToolRuns :many
SELECT r.tool_run_id, r.integration_id, coalesce(r.ordinal, 0)::integer AS ordinal, r.tool, r.purpose, r.arguments,
    r.window_from, r.window_until, r.outcome, r.truncated, r.summary, r.sources, r.error,
    r.started_at, r.finished_at, r.window_applied, r.model_clipped
          FROM investigation_tool_run r
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
         WHERE r.org_id = sqlc.arg(org_id) AND r.outcome IS NOT NULL AND NOT EXISTS (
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
    WHERE private.source = 'slack')
           AND (r.investigation_id = sqlc.arg(investigation_id)::uuid OR r.execution_id = (
                SELECT execution_id FROM agent_execution WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)::uuid))
         ORDER BY r.ordinal, r.started_at, r.tool_run_id;

-- name: GetVisibleToolRunObservation :one
SELECT r.tool_run_id, r.integration_id, coalesce(r.ordinal, 0)::integer AS ordinal, r.tool, r.purpose, r.arguments,
    r.window_from, r.window_until, r.outcome, r.truncated, r.summary, r.sources, r.error,
    r.started_at, r.finished_at, r.window_applied, r.model_clipped, r.observation_text,
        coalesce(integration.name, '')::text AS integration_name, coalesce(integration.provider, '')::text AS integration_type, i.investigation_id,
        e.conversation_id, coalesce(CASE WHEN e.conversation_id IS NOT NULL THEN e.execution_id END, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS owner_execution_id
        FROM investigation_tool_run r
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        LEFT JOIN integration ON integration.org_id = r.org_id AND integration.integration_id = r.integration_id
        WHERE r.org_id = sqlc.arg(org_id) AND r.tool_run_id = sqlc.arg(tool_run_id) AND r.outcome IS NOT NULL
        AND ((i.investigation_id IS NOT NULL AND NOT EXISTS (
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
    WHERE private.source = 'slack'))
        OR (r.investigation_id IS NULL AND e.investigation_id IS NULL
            AND e.conversation_id IS NOT NULL AND source.conversation_id = e.conversation_id
            AND source.source = 'web' AND source.deleted_at IS NULL));

-- name: HasMissingVisibleToolRunEvidence :one
SELECT EXISTS (
        SELECT 1 FROM unnest(sqlc.arg(tool_run_ids)::uuid[]) AS reference(tool_run_id)
        WHERE NOT EXISTS (SELECT 1 FROM investigation_tool_run r
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
             WHERE r.org_id = sqlc.arg(org_id) AND r.tool_run_id = reference.tool_run_id
               AND r.outcome IS NOT NULL AND (r.outcome = sqlc.arg(succeeded)::smallint OR sqlc.arg(allow_failed)::boolean)
               AND ((source.conversation_id IS NULL OR source.source = 'web') OR source.conversation_id = sqlc.narg(conversation_id)::uuid)
               AND NOT EXISTS (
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
                   AND private.conversation_id IS DISTINCT FROM sqlc.narg(conversation_id)::uuid)))::boolean AS missing;

-- name: ResolveHistoricalToolRunEvidence :many
SELECT reference.position::bigint AS position, r.tool_run_id
    FROM ROWS FROM (unnest(sqlc.arg(tool_run_ids)::uuid[]), unnest(sqlc.arg(investigation_ids)::uuid[]), unnest(sqlc.arg(ordinals)::bigint[])) WITH ORDINALITY
        AS reference(tool_run_id, investigation_id, ordinal, position)
    JOIN investigation_tool_run r ON r.org_id = sqlc.arg(org_id) AND (
        (nullif(reference.investigation_id, '00000000-0000-0000-0000-000000000000'::uuid) IS NULL AND reference.ordinal = 0 AND r.tool_run_id = nullif(reference.tool_run_id, '00000000-0000-0000-0000-000000000000'::uuid))
        OR (r.investigation_id = nullif(reference.investigation_id, '00000000-0000-0000-0000-000000000000'::uuid) AND r.ordinal = reference.ordinal
            AND (nullif(reference.tool_run_id, '00000000-0000-0000-0000-000000000000'::uuid) IS NULL OR r.tool_run_id = nullif(reference.tool_run_id, '00000000-0000-0000-0000-000000000000'::uuid)))
    )
LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
LEFT JOIN conversation source ON source.org_id = r.org_id
    AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
    WHERE r.outcome = sqlc.arg(succeeded)::smallint
      AND ((source.conversation_id IS NULL OR source.source = 'web') OR source.conversation_id = sqlc.narg(conversation_id)::uuid)
      AND NOT EXISTS (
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
WHERE private.source = 'slack' AND private.conversation_id IS DISTINCT FROM sqlc.narg(conversation_id)::uuid);
