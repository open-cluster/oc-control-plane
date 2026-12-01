-- name: PostmortemIncident :one
SELECT title, status, first_seen_at, resolved_at
FROM incident
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id);

-- name: CreatePostmortemDraft :one
INSERT INTO postmortem (incident_id, org_id, status, revision, document, updated_at)
VALUES (sqlc.arg(incident_id), sqlc.arg(org_id), sqlc.arg(status), 1, sqlc.arg(document), now())
RETURNING *;
