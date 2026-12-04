-- name: EnqueueRelayToolJob :execrows
INSERT INTO relay_job (
    org_id, job_id, integration_id, registration_id,
    capability_id, capability_version, arguments, tool_run_id
)
SELECT i.org_id, sqlc.arg(job_id), i.integration_id, i.relay_id,
       sqlc.arg(capability_id), sqlc.arg(capability_version), sqlc.arg(arguments), sqlc.arg(tool_run_id)::uuid
FROM integration i
WHERE i.org_id = sqlc.arg(org_id)::uuid
  AND i.integration_id = sqlc.arg(integration_id)::uuid
  AND i.relay_id = sqlc.arg(registration_id)::uuid
  AND NOT i.disconnected
  AND i.verification_status = 'verified'
  AND i.verified_at IS NOT NULL
  AND sqlc.arg(capability_id)::text = ANY(i.verification_grants)
  AND EXISTS (
      SELECT 1 FROM investigation_tool_run r
      WHERE r.org_id = i.org_id
        AND r.tool_run_id = sqlc.arg(tool_run_id)::uuid
        AND r.execution_id = sqlc.arg(execution_id)::uuid
        AND r.integration_id = i.integration_id
        AND r.outcome IS NULL
  )
FOR SHARE OF i
ON CONFLICT (org_id, tool_run_id) WHERE tool_run_id IS NOT NULL DO NOTHING;
