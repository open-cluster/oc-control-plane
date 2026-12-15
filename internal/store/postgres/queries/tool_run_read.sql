-- name: ListCompletedInvestigationToolRuns :many
SELECT r.tool_run_id, r.integration_id, coalesce(r.ordinal, 0)::integer AS ordinal, r.tool, r.purpose, r.arguments,
    r.window_from, r.window_until, r.outcome, r.truncated, r.summary, r.sources, r.error,
    r.started_at, r.finished_at, r.window_applied, r.model_clipped
          FROM investigation_tool_run r
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
         WHERE r.org_id = sqlc.arg(org_id) AND r.outcome IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM conversation private
     WHERE private.org_id = i.org_id AND private.source = 'slack'
       AND (private.conversation_id = i.conversation_id OR private.conversation_id IN (
            SELECT cited.conversation_id
              FROM (SELECT i.org_id, i.conclusion AS body) doc
              CROSS JOIN LATERAL (
                  SELECT i.conversation_id
    FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
    JOIN investigation i ON i.org_id = doc.org_id AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
                  UNION ALL
    SELECT source.conversation_id
      FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
      JOIN investigation_tool_run r ON r.org_id = doc.org_id AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
              ) cited)))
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
    SELECT 1 FROM conversation private
     WHERE private.org_id = i.org_id AND private.source = 'slack'
       AND (private.conversation_id = i.conversation_id OR private.conversation_id IN (
            SELECT cited.conversation_id
              FROM (SELECT i.org_id, i.conclusion AS body) doc
              CROSS JOIN LATERAL (
                  SELECT i.conversation_id
    FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
    JOIN investigation i ON i.org_id = doc.org_id AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
                  UNION ALL
    SELECT source.conversation_id
      FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
      JOIN investigation_tool_run r ON r.org_id = doc.org_id AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
              ) cited))))
        OR (r.investigation_id IS NULL AND e.investigation_id IS NULL
            AND e.conversation_id IS NOT NULL AND source.conversation_id = e.conversation_id
            AND source.source = 'web' AND source.deleted_at IS NULL));

-- name: MissingVisibleToolRunEvidence :one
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
    SELECT 1 FROM conversation private
     WHERE private.org_id = i.org_id AND private.source = 'slack'
       AND (private.conversation_id = i.conversation_id OR private.conversation_id IN (
            SELECT cited.conversation_id
              FROM (SELECT i.org_id, i.conclusion AS body) doc
              CROSS JOIN LATERAL (
                  SELECT i.conversation_id
    FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
    JOIN investigation i ON i.org_id = doc.org_id AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
                  UNION ALL
    SELECT source.conversation_id
      FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
      JOIN investigation_tool_run r ON r.org_id = doc.org_id AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
    THEN (ref.value #>> '{}')::uuid END
    LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
    LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
    LEFT JOIN conversation source ON source.org_id = r.org_id
        AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
              ) cited))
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
SELECT 1 FROM conversation private
 WHERE private.org_id = i.org_id AND private.source = 'slack'
   AND (private.conversation_id = i.conversation_id OR private.conversation_id IN (
        SELECT cited.conversation_id
          FROM (SELECT i.org_id, i.conclusion AS body) doc
          CROSS JOIN LATERAL (
              SELECT i.conversation_id
FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
JOIN investigation i ON i.org_id = doc.org_id AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
THEN (ref.value #>> '{}')::uuid END
              UNION ALL
SELECT source.conversation_id
  FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
  JOIN investigation_tool_run r ON r.org_id = doc.org_id AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
THEN (ref.value #>> '{}')::uuid END
LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
LEFT JOIN conversation source ON source.org_id = r.org_id
    AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
          ) cited)) AND private.conversation_id IS DISTINCT FROM sqlc.narg(conversation_id)::uuid);
