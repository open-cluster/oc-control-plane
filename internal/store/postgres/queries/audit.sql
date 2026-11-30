-- name: DeclaredAuditRetentions :many
SELECT org_id, audit_retention_days
FROM organization
WHERE audit_retention_days > 0
ORDER BY org_id;

-- name: InsertAuditEvent :exec
INSERT INTO audit_event (
    event_id, org_id, actor_kind, actor_id, actor_display_name, action,
    target_kind, target_id, outcome, source_address, request_id, detail, occurred_at
) VALUES (
    sqlc.arg(event_id), NULLIF(sqlc.arg(organization)::text, '')::uuid,
    sqlc.arg(actor_kind), sqlc.arg(actor_id), sqlc.arg(actor_display_name), sqlc.arg(action),
    sqlc.arg(target_kind), sqlc.arg(target_id), sqlc.arg(outcome), sqlc.arg(source_address),
    sqlc.arg(request_id), sqlc.arg(detail), sqlc.arg(occurred_at)
);
