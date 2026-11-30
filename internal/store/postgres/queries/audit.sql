-- name: DeclaredAuditRetentions :many
SELECT org_id, audit_retention_days
FROM organization
WHERE audit_retention_days > 0
ORDER BY org_id;
