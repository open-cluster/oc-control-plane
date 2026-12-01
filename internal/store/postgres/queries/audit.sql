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

-- name: ListAuditEvents :many
SELECT event_id, actor_kind, actor_id, actor_display_name, action, target_kind,
       target_id, outcome, source_address, request_id, detail, occurred_at
FROM audit_event
WHERE org_id = sqlc.arg(org_id)::uuid
  AND (sqlc.narg(before_time)::timestamptz IS NULL
       OR (occurred_at, event_id) < (sqlc.narg(before_time)::timestamptz, sqlc.narg(before_id)::uuid))
ORDER BY occurred_at DESC, event_id DESC
LIMIT sqlc.arg(page_size);

-- name: AllowAuditPruning :exec
SELECT set_config('opencluster.audit_retention', 'pruning', TRUE);

-- name: PruneAuditEvents :execrows
DELETE FROM audit_event
WHERE event_id IN (
    SELECT expired.event_id
    FROM audit_event expired
    WHERE expired.org_id = sqlc.arg(org_id)::uuid AND expired.occurred_at < sqlc.arg(before_time)
    ORDER BY expired.occurred_at, expired.event_id
    LIMIT sqlc.arg(batch_size)::bigint
);

-- name: OrganizationAuditRetention :one
SELECT audit_retention_days
FROM organization
WHERE org_id = sqlc.arg(org_id);

-- name: LockOrganizationAuditRetention :one
SELECT audit_retention_days
FROM organization
WHERE org_id = sqlc.arg(org_id)
FOR UPDATE;

-- name: SetOrganizationAuditRetention :exec
UPDATE organization
SET audit_retention_days = sqlc.arg(audit_retention_days)::bigint
WHERE org_id = sqlc.arg(org_id);
