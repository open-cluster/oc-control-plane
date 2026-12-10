-- name: LockPostmortemIncident :one
SELECT (status = sqlc.arg(resolved_status)::smallint AND resolved_at IS NOT NULL)::boolean AS eligible
FROM incident
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)
FOR UPDATE;

-- name: GetPostmortemRequest :one
SELECT user_id, input_digest
FROM postmortem_generation
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)
  AND operation_id = sqlc.arg(operation_id);

-- name: InsertPostmortemGeneration :exec
INSERT INTO postmortem_generation (
    org_id, incident_id, operation_id, user_id, session_id, source_address, request_id,
    expected_revision, expected_status, human_input, input_digest, job_id
) VALUES (
    sqlc.arg(org_id), sqlc.arg(incident_id), sqlc.arg(operation_id), sqlc.arg(user_id),
    sqlc.arg(session_id), sqlc.arg(source_address), sqlc.arg(request_id),
    sqlc.arg(expected_revision), sqlc.arg(expected_status), sqlc.arg(human_input),
    sqlc.arg(input_digest), sqlc.arg(job_id)
);

-- name: GetPendingPostmortemGeneration :one
SELECT expected_revision, expected_status, human_input
FROM postmortem_generation
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)
  AND operation_id = sqlc.arg(operation_id) AND job_id = sqlc.arg(job_id) AND outcome = '';

-- name: LockPostmortemRequester :one
SELECT g.user_id, g.session_id, g.source_address, g.request_id, u.display_name, u.email, membership.role
FROM postmortem_generation g
JOIN organization_membership membership ON membership.org_id = g.org_id AND membership.user_id = g.user_id
JOIN app_user u ON u.user_id = g.user_id AND u.disabled_at IS NULL
WHERE g.org_id = sqlc.arg(org_id) AND g.incident_id = sqlc.arg(incident_id)
  AND g.operation_id = sqlc.arg(operation_id)
FOR SHARE OF membership, u;

-- name: FinishPostmortemGeneration :execrows
UPDATE postmortem_generation
SET outcome = sqlc.arg(outcome), revision = sqlc.arg(revision),
    error_message = sqlc.arg(error_message), human_input = '{}'::jsonb
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)
  AND operation_id = sqlc.arg(operation_id) AND job_id = sqlc.arg(job_id) AND outcome = '';
