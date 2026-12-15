-- name: PostmortemIncident :one
SELECT title, status, first_seen_at, resolved_at
FROM incident
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id);

-- name: CreatePostmortemDraft :one
INSERT INTO postmortem (incident_id, org_id, status, revision, document, updated_at)
VALUES (sqlc.arg(incident_id), sqlc.arg(org_id), sqlc.arg(status), 1, sqlc.arg(document), now())
RETURNING *;

-- name: WebPostmortem :one
SELECT p.*
FROM postmortem p
WHERE p.incident_id = sqlc.arg(incident_id) AND p.org_id = sqlc.arg(org_id) AND NOT p.source_restricted AND NOT EXISTS (
    SELECT 1 FROM LATERAL (VALUES (p.org_id, p.document)) AS doc(org_id, body)
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    ));

-- name: LockWebPostmortem :one
SELECT p.*
FROM postmortem p
WHERE p.incident_id = sqlc.arg(incident_id) AND p.org_id = sqlc.arg(org_id) AND NOT p.source_restricted AND NOT EXISTS (
    SELECT 1 FROM LATERAL (VALUES (p.org_id, p.document)) AS doc(org_id, body)
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    ))
FOR UPDATE;

-- name: ReplaceWebPostmortemDraft :one
UPDATE postmortem p
SET status = sqlc.arg(status), revision = sqlc.arg(revision)::bigint::integer, document = sqlc.arg(document),
    updated_at = now(), reviewed_at = NULL, reviewed_by_user_id = NULL
WHERE p.incident_id = sqlc.arg(incident_id) AND p.org_id = sqlc.arg(org_id) AND NOT p.source_restricted AND NOT EXISTS (
    SELECT 1 FROM LATERAL (VALUES (p.org_id, p.document)) AS doc(org_id, body)
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    ))
RETURNING *;

-- name: LockPostmortemTestimony :many
SELECT conversation_id
FROM conversation
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)::uuid
  AND source = 'web' AND deleted_at IS NULL
  AND conversation_id = ANY(sqlc.arg(conversation_ids)::uuid[])
FOR SHARE;

-- name: PostmortemDocumentUsesPrivateSources :one
SELECT EXISTS (
    SELECT 1 FROM (SELECT sqlc.arg(org_id)::uuid AS org_id, sqlc.arg(document)::jsonb AS body) doc
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    )
)::boolean AS uses_private_sources;

-- name: CorrectWebPostmortem :one
UPDATE postmortem p
SET revision = sqlc.arg(revision)::bigint::integer, document = sqlc.arg(document)::jsonb, updated_at = now()
WHERE p.incident_id = sqlc.arg(incident_id) AND p.org_id = sqlc.arg(org_id) AND NOT EXISTS (
    SELECT 1 FROM (SELECT sqlc.arg(org_id)::uuid AS org_id, sqlc.arg(document)::jsonb AS body) doc
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    )
)
RETURNING *;

-- name: ReviewWebPostmortem :one
UPDATE postmortem p
SET status = sqlc.arg(reviewed_status), reviewed_at = now(),
    reviewed_by_user_id = sqlc.arg(user_id)::uuid, updated_at = now()
WHERE p.incident_id = sqlc.arg(incident_id) AND p.org_id = sqlc.arg(org_id) AND p.status = sqlc.arg(draft_status) AND NOT p.source_restricted AND NOT EXISTS (
    SELECT 1 FROM LATERAL (VALUES (p.org_id, p.document)) AS doc(org_id, body)
    WHERE EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run r ON r.org_id = doc.org_id
          AND r.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
        LEFT JOIN investigation i ON i.org_id = r.org_id
          AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
        JOIN conversation private ON private.org_id = r.org_id
          AND private.conversation_id = coalesce(e.conversation_id, i.conversation_id)
        WHERE private.source = 'slack'
    ) OR EXISTS (
        SELECT 1
        FROM jsonb_path_query(doc.body, '$.**.investigationId') ref(value)
        JOIN investigation i ON i.org_id = doc.org_id
          AND i.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        WHERE EXISTS (
            SELECT 1 FROM conversation own
            WHERE own.org_id = i.org_id AND own.conversation_id = i.conversation_id AND own.source = 'slack'
            UNION ALL
            SELECT 1
            FROM LATERAL (VALUES (i.org_id, i.conclusion))
                AS investigation_source(org_id, body)
            CROSS JOIN LATERAL (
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
        )
    ))
RETURNING *;

-- name: ListPostmortemAlertEvents :many
SELECT title, summary, started_at
  FROM alert_event
 WHERE incident_id = sqlc.arg(incident_id)::uuid AND org_id = sqlc.arg(org_id)
 ORDER BY started_at, alert_event_id LIMIT sqlc.arg(row_limit)::bigint;

-- name: ListPostmortemConclusions :many
SELECT i.investigation_id, i.conclusion
          FROM investigation i
    LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
         WHERE i.incident_id = sqlc.arg(incident_id)::uuid AND i.org_id = sqlc.arg(org_id) AND CASE
    WHEN e.status = 'completed' THEN 2
    WHEN e.status = 'failed' THEN 3
    WHEN e.status = 'cancelled' THEN 4
    WHEN e.execution_id IS NOT NULL THEN 1
    ELSE i.status
END::smallint = sqlc.arg(concluded_status)::smallint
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
         ORDER BY i.created_at, i.investigation_id LIMIT sqlc.arg(row_limit)::bigint;

-- name: ListPostmortemRunEvidence :many
SELECT i.investigation_id, r.tool_run_id, coalesce(r.ordinal, 0)::integer AS ordinal, r.tool, r.purpose,
           r.outcome, r.summary, r.started_at, r.finished_at
      FROM investigation_tool_run r
LEFT JOIN agent_execution e ON e.org_id = r.org_id AND e.execution_id = r.execution_id
LEFT JOIN investigation i ON i.org_id = r.org_id AND i.investigation_id = coalesce(r.investigation_id, e.investigation_id)
LEFT JOIN conversation source ON source.org_id = r.org_id
    AND source.conversation_id = coalesce(e.conversation_id, i.conversation_id)
     WHERE i.incident_id = sqlc.arg(incident_id)::uuid AND r.org_id = sqlc.arg(org_id) AND r.outcome IS NOT NULL AND NOT EXISTS (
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
     ORDER BY i.created_at, r.ordinal, r.started_at, r.tool_run_id LIMIT sqlc.arg(row_limit)::bigint;

-- name: ListPostmortemTimeline :many
SELECT i.investigation_id::text AS investigation_id, point.at::timestamptz AS occurred_at, point.description::text AS description
          FROM investigation i
          LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
          CROSS JOIN LATERAL (VALUES
              (e.started_at, 'Investigation started'),
              (i.concluded_at,
               CASE CASE
    WHEN e.status = 'completed' THEN 2
    WHEN e.status = 'failed' THEN 3
    WHEN e.status = 'cancelled' THEN 4
    WHEN e.execution_id IS NOT NULL THEN 1
    ELSE i.status
END::smallint WHEN 2 THEN 'Investigation concluded'
                             WHEN 3 THEN 'Investigation failed'
                             WHEN 4 THEN 'Investigation cancelled' END)
          ) point(at, description)
         WHERE i.incident_id = sqlc.arg(incident_id)::uuid AND i.org_id = sqlc.arg(org_id) AND point.at IS NOT NULL AND point.description IS NOT NULL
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
    WHERE private.source = 'slack') ORDER BY occurred_at, i.investigation_id LIMIT sqlc.arg(row_limit)::bigint;

-- name: ListPostmortemMessages :many
SELECT m.conversation_id, m.author_name, m.text, m.created_at
      FROM conversation_message m
      JOIN conversation c
        ON c.org_id = m.org_id AND c.conversation_id = m.conversation_id
      LEFT JOIN investigation i
        ON i.org_id = m.org_id AND i.investigation_id = m.investigation_id
     WHERE c.incident_id = sqlc.arg(incident_id)::uuid AND m.org_id = sqlc.arg(org_id) AND c.source = 'web' AND c.deleted_at IS NULL
       AND m.role = sqlc.arg(message_role) AND btrim(m.author_id) <> '' AND btrim(m.author_name) <> '' AND NOT EXISTS (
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
     ORDER BY m.created_at, m.conversation_id, m.sequence LIMIT sqlc.arg(row_limit)::bigint;
