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

-- name: ClaimRelayJobs :many
UPDATE relay_job
   SET status           = 1,
       lease_session    = sqlc.arg(session_id)::uuid,
       lease_epoch      = lease_epoch + 1,
       lease_expires_at = now() + sqlc.arg(lease_for)::text::interval
 WHERE cancel_requested_at IS NULL AND status IN (0, 1) AND job_id IN (
       SELECT available.job_id
         FROM relay_job AS available
        WHERE available.org_id = sqlc.arg(org_id)
          AND available.registration_id = sqlc.arg(registration_id)
          AND available.cancel_requested_at IS NULL
          AND EXISTS (SELECT 1 FROM integration
                       WHERE integration.org_id = available.org_id
                         AND integration.integration_id = available.integration_id
                         AND NOT integration.disconnected)
          AND (available.status = 0 OR (available.status = 1 AND available.lease_expires_at <= now()))
        ORDER BY available.created_at
        -- Capacity is a ceiling on what this session holds at once, not a batch size,
        -- so what it already holds is subtracted. Claiming a full batch every round
        -- would lease a whole backlog to one relay within minutes and strand it there.
        -- Leases that have run out are not counted: they are claimable again, and the
        -- rows below may well be those very jobs.
        LIMIT GREATEST(sqlc.arg(capacity)::bigint - (SELECT count(*)
                               FROM relay_job held
                              WHERE held.org_id           = sqlc.arg(org_id)
                                AND held.lease_session    = sqlc.arg(session_id)::uuid
                                AND held.status           = 1
                                AND held.lease_expires_at > now()), 0)
        -- Concurrent claimers take disjoint work instead of blocking on each other.
        FOR UPDATE SKIP LOCKED)
RETURNING job_id, integration_id, registration_id, capability_id, capability_version,
          arguments, lease_session, lease_epoch, created_at;

-- name: AdoptRelayJobLeases :many
UPDATE relay_job
   SET lease_session    = sqlc.arg(session_id)::uuid,
       lease_expires_at = now() + sqlc.arg(lease_for)::text::interval
  FROM ROWS FROM (
      unnest(sqlc.arg(job_ids)::uuid[]), unnest(sqlc.arg(lease_epochs)::bigint[])
  ) AS declared(job_id, lease_epoch)
 WHERE relay_job.job_id          = declared.job_id
   AND relay_job.lease_epoch     = declared.lease_epoch
   AND relay_job.org_id          = sqlc.arg(org_id)
   AND relay_job.registration_id = sqlc.arg(registration_id)
   AND relay_job.status          = 1
RETURNING relay_job.job_id;

-- name: ReleaseStrandedRelayLeases :execrows
UPDATE relay_job
   SET status           = CASE WHEN cancel_requested_at IS NOT NULL THEN 4 ELSE 0 END,
       terminal_at      = CASE WHEN cancel_requested_at IS NOT NULL THEN now() END,
       lease_session    = NULL,
       lease_expires_at = NULL,
       -- Raised here rather than left for the next claim. Releasing a lease ends that
       -- execution's claim on the job, and until the generation moves, a late result
       -- from it reads as an execution nothing has superseded — so the relay would be
       -- told nothing, keep the result, and resend it forever against a job that is
       -- already on its way to being run again.
       lease_epoch      = lease_epoch + 1
 WHERE org_id     = sqlc.arg(org_id)
   AND registration_id  = sqlc.arg(registration_id)
   AND status           = 1
   AND lease_session IS DISTINCT FROM sqlc.arg(session_id)::uuid;

-- name: RequestRelayJobCancellation :one
UPDATE relay_job
   SET status              = CASE WHEN status = 0 THEN 4 ELSE status END,
       terminal_at         = CASE WHEN status = 0 THEN now() ELSE terminal_at END,
       -- Coalesced so asking twice does not move the moment it was first asked.
       cancel_requested_at = COALESCE(cancel_requested_at, now())
 WHERE job_id       = sqlc.arg(job_id)
   AND org_id = sqlc.arg(org_id)
   AND status IN (0, 1)
RETURNING status;

-- name: ListPendingRelayJobCancellations :many
SELECT job_id, lease_session, lease_epoch
  FROM relay_job
 WHERE org_id        = sqlc.arg(org_id)
   AND lease_session       = sqlc.arg(session_id)::uuid
   AND status              = 1
   AND cancel_requested_at IS NOT NULL;

-- name: GetRelayJobOutcome :one
SELECT status, result, coalesce(terminal_at, 'epoch'::timestamptz)::timestamptz AS terminal_at
  FROM relay_job WHERE org_id = sqlc.arg(org_id) AND job_id = sqlc.arg(job_id);

-- name: RecordRelayJobResult :execrows
UPDATE relay_job
   SET status           = sqlc.arg(status),
       result           = sqlc.arg(result),
       terminal_at      = now(),
       lease_expires_at = NULL,
       lease_session    = NULL
 WHERE job_id        = sqlc.arg(job_id)
   AND org_id  = sqlc.arg(org_id)
   AND status        = 1
   AND lease_session = sqlc.arg(session_id)::uuid
   AND lease_epoch   = sqlc.arg(lease_epoch);

-- name: GetRelayJobFence :one
SELECT status, lease_epoch FROM relay_job WHERE job_id = sqlc.arg(job_id) AND org_id = sqlc.arg(org_id);
