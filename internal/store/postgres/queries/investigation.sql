-- name: CreateManualInvestigation :one
INSERT INTO investigation (
    investigation_id, org_id, incident_id, conversation_id, subject,
    window_from, window_until, requested_by, request_key, request_hash
) VALUES (
    sqlc.arg(investigation_id), sqlc.arg(org_id), sqlc.narg(incident_id), sqlc.narg(conversation_id),
    sqlc.arg(subject), sqlc.arg(window_from), sqlc.arg(window_until), sqlc.narg(requested_by),
    nullif(sqlc.arg(request_key)::text, ''), sqlc.narg(request_hash)
)
RETURNING *;

-- name: MatchInvestigationRequest :one
SELECT i.investigation_id, e.execution_id, (i.request_hash = sqlc.arg(request_hash)::bytea)::boolean AS identical
FROM investigation i
JOIN agent_execution e USING (org_id, investigation_id)
WHERE i.org_id = sqlc.arg(org_id) AND i.requested_by = sqlc.arg(requested_by)::uuid
  AND i.request_key = sqlc.arg(request_key)::text;

-- name: LockInvestigationConversation :one
SELECT conversation_id
FROM conversation
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
  AND source = 'web' AND deleted_at IS NULL
FOR SHARE;

-- name: CountWaitingInvestigations :one
SELECT count(*)
FROM investigation i
LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
WHERE i.org_id = sqlc.arg(org_id)
  AND ((e.execution_id IS NULL AND i.status = 1)
       OR (e.status = 'queued' AND e.started_at IS NULL));

-- name: InvestigationConversationHasPending :one
SELECT EXISTS (
    SELECT 1 FROM investigation i
    LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
    WHERE i.org_id = sqlc.arg(org_id) AND i.conversation_id = sqlc.arg(conversation_id)::uuid
      AND ((e.execution_id IS NULL AND i.status = 1) OR e.status IN ('queued', 'running', 'needs_input'))
);

-- name: LockInvestigation :one
SELECT 1
FROM investigation
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)
FOR NO KEY UPDATE;

-- name: InvestigationAgentInput :one
SELECT subject, incident_id
FROM investigation
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id);

-- name: InvestigationTrigger :one
SELECT i.incident_id, i.integration_id, i.title, i.status, i.first_seen_at, i.last_seen_at,
       coalesce(source.labels, '{}'::jsonb)::jsonb AS labels,
       coalesce(source.annotations, '{}'::jsonb)::jsonb AS annotations,
       coalesce(source.generator_url, '')::text AS generator_url
FROM incident i
LEFT JOIN LATERAL (
    SELECT a.labels, a.annotations, a.generator_url
    FROM alert_event a
    WHERE a.org_id = i.org_id AND a.incident_id = i.incident_id
    ORDER BY a.started_at DESC
    LIMIT 1
) source ON true
WHERE i.org_id = sqlc.arg(org_id) AND i.incident_id = sqlc.arg(incident_id);

-- name: OpenAutomaticInvestigations :exec
WITH opened AS (
    INSERT INTO investigation (investigation_id, org_id, incident_id, subject, window_from,
                               window_until, automatic_incident)
    SELECT gen_random_uuid(), i.org_id, i.incident_id, i.title,
           i.first_seen_at - (sqlc.arg(window_lead_micros)::bigint * interval '1 microsecond'),
           i.last_seen_at, true
    FROM incident i
    WHERE i.org_id = sqlc.arg(org_id) AND i.incident_id = ANY(sqlc.arg(incident_ids)::uuid[])
    RETURNING org_id, investigation_id
)
INSERT INTO agent_execution (org_id, execution_id, investigation_id)
SELECT org_id, gen_random_uuid(), investigation_id FROM opened;

-- name: CancelInvestigationRelayJobs :exec
UPDATE relay_job
SET status = CASE WHEN status = 0 THEN 4 ELSE status END,
    terminal_at = CASE WHEN status = 0 THEN now() ELSE terminal_at END,
    cancel_requested_at = coalesce(cancel_requested_at, now())
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)::uuid
  AND status IN (0, 1);

-- name: InvestigationCandidates :many
SELECT sqlc.embed(integration),
       (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
        FROM integration_installation installed
        WHERE installed.org_id = integration.org_id
          AND installed.integration_id = integration.integration_id)::jsonb AS installation
FROM integration
WHERE integration.org_id = sqlc.arg(org_id) AND NOT integration.disconnected
ORDER BY integration.name;

-- name: FinishAgentInvestigation :execrows
UPDATE investigation
SET conclusion = sqlc.arg(conclusion), error = sqlc.arg(error), concluded_at = now(),
    spend_input_tokens = sqlc.arg(input_tokens), spend_output_tokens = sqlc.arg(output_tokens)
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)
  AND concluded_at IS NULL;

-- name: RecordAgentInvestigationCancellation :one
UPDATE investigation
SET concluded_at = now()
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id)
RETURNING concluded_at;

-- name: CancelRetainedInvestigation :one
UPDATE investigation
SET status = 4, concluded_at = now(), cancel_requested_at = now()
WHERE org_id = sqlc.arg(org_id) AND investigation_id = sqlc.arg(investigation_id) AND status = 1
RETURNING concluded_at;

-- name: GetInvestigationDetails :one
SELECT i.investigation_id, i.incident_id,
           i.conversation_id, i.subject, i.window_from, i.window_until, CASE
    WHEN e.status = 'completed' THEN 2
    WHEN e.status = 'failed' THEN 3
    WHEN e.status = 'cancelled' THEN 4
    WHEN e.execution_id IS NOT NULL THEN 1
    ELSE i.status
END::smallint AS lifecycle_status, i.conclusion,
           i.stopped_by, i.error, i.spend_input_tokens, i.spend_output_tokens, i.created_at, i.concluded_at,
           (e.started_at IS NOT NULL)::boolean AS claimed, e.execution_id
FROM investigation i
LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
WHERE i.investigation_id = sqlc.arg(investigation_id)
  AND i.org_id = sqlc.arg(org_id)
  AND (NOT sqlc.arg(web_only)::boolean OR NOT EXISTS (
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
    WHERE private.source = 'slack'));

-- name: LockWebInvestigation :one
SELECT 1::integer AS locked
FROM investigation i
WHERE i.investigation_id = sqlc.arg(investigation_id)
  AND i.org_id = sqlc.arg(org_id)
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
    WHERE private.source = 'slack')
FOR NO KEY UPDATE OF i;
