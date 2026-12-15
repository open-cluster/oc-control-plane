
-- name: RecordRelaySessionOpened :exec
UPDATE relay_registration
   SET session_id         = sqlc.arg(session_id)::uuid,
       session_started_at = now(),
       session_ended_at   = NULL,
       last_seen_at       = now(),
       session_peer       = sqlc.arg(session_peer)::text
 WHERE org_id = sqlc.arg(org_id) AND registration_id = sqlc.arg(registration_id);

-- name: RecordRelaySessionHeard :exec
UPDATE relay_registration
   SET last_seen_at = now()
 WHERE org_id = sqlc.arg(org_id) AND registration_id = sqlc.arg(registration_id) AND session_id = sqlc.arg(session_id)::uuid;

-- name: RecordRelaySessionClosed :exec
UPDATE relay_registration
   SET session_ended_at = now()
 WHERE org_id = sqlc.arg(org_id) AND registration_id = sqlc.arg(registration_id) AND session_id = sqlc.arg(session_id)::uuid
   AND session_ended_at IS NULL;

-- name: ConsumeRelayBootstrapToken :execrows
UPDATE relay_bootstrap_token
   SET consumed_at = now()
 WHERE bootstrap_digest = sqlc.arg(token_digest)
   AND org_id = sqlc.arg(org_id)
   AND consumed_at IS NULL
   AND revoked_at IS NULL
   AND expires_at > now();

-- name: GetRelayBootstrapRefusal :one
SELECT org_id,
       (consumed_at IS NOT NULL)::boolean AS consumed,
       (revoked_at IS NOT NULL)::boolean AS revoked,
       (expires_at <= now())::boolean AS expired
  FROM relay_bootstrap_token
 WHERE bootstrap_digest = sqlc.arg(token_digest);

-- name: InsertRelayRegistration :exec
INSERT INTO relay_registration
    (registration_id, org_id, credential_digest,
     cluster_fingerprint, relay_version, protocol_version, capabilities)
VALUES (sqlc.arg(registration_id), sqlc.arg(org_id), sqlc.arg(credential_digest), sqlc.arg(cluster_fingerprint), sqlc.arg(relay_version), sqlc.narg(protocol_version), sqlc.arg(capabilities));

-- name: VerifyRelayRegistrationCredential :one
SELECT (credential_digest = sqlc.arg(credential_digest))::boolean AS matches
  FROM relay_registration
 WHERE registration_id = sqlc.arg(registration_id)
   AND org_id    = sqlc.arg(org_id)
   AND revoked_at IS NULL;

-- name: IssueRelayBootstrapToken :exec
INSERT INTO relay_bootstrap_token (bootstrap_digest, org_id, expires_at)
VALUES (sqlc.arg(token_digest), sqlc.arg(org_id), sqlc.arg(expires_at));

-- name: RecordRelaySessionConflict :execrows
UPDATE relay_registration
SET session_conflict_at = now(),
    -- Preserve the high-water mark across later quieter sightings.
    session_conflict_hosts = GREATEST(session_conflict_hosts, sqlc.arg(distinct_hosts)::bigint::integer)
WHERE registration_id = sqlc.arg(registration_id) AND org_id = sqlc.arg(org_id);

-- name: RelaySessionConflict :one
SELECT session_conflict_at, session_conflict_hosts
FROM relay_registration
WHERE registration_id = sqlc.arg(registration_id) AND org_id = sqlc.arg(org_id);

-- name: ClearRelaySessionConflict :execrows
UPDATE relay_registration
SET session_conflict_at = NULL, session_conflict_hosts = 0
WHERE registration_id = sqlc.arg(registration_id) AND org_id = sqlc.arg(org_id)
  AND session_conflict_at IS NOT NULL;

-- name: RelayRegistrationExists :one
SELECT true::boolean AS present
FROM relay_registration
WHERE registration_id = sqlc.arg(registration_id) AND org_id = sqlc.arg(org_id);

-- name: CountRelayRoster :one
SELECT count(*) AS total,
       count(*) FILTER (WHERE (registration.revoked_at IS NULL
                                       AND registration.session_ended_at IS NULL
                                       AND registration.last_seen_at IS NOT NULL
                                       AND registration.last_seen_at > now() - sqlc.arg(liveness_window)::interval)) AS connected,
       count(*) FILTER (WHERE NOT (registration.revoked_at IS NULL
                                       AND registration.session_ended_at IS NULL
                                       AND registration.last_seen_at IS NOT NULL
                                       AND registration.last_seen_at > now() - sqlc.arg(liveness_window)::interval) AND registration.revoked_at IS NULL) AS disconnected,
       count(*) FILTER (WHERE registration.revoked_at IS NOT NULL) AS revoked,
       count(*) FILTER (WHERE registration.session_conflict_at IS NOT NULL) AS degraded,
       (SELECT count(*) FROM relay_job job WHERE job.org_id = sqlc.arg(org_id) AND job.status = 1)::bigint AS active_requests
FROM relay_registration registration
WHERE registration.org_id = sqlc.arg(org_id);

-- name: ListRelayFailures :many
SELECT job_id, capability_id, capability_version, integration_id, status, terminal_at
FROM relay_job
WHERE org_id = sqlc.arg(org_id) AND registration_id = sqlc.arg(registration_id) AND status IN (3, 4)
  AND (sqlc.narg(after_at)::timestamptz IS NULL OR
       (terminal_at, job_id) < (sqlc.narg(after_at)::timestamptz, sqlc.narg(after_id)::uuid))
ORDER BY terminal_at DESC, job_id DESC
LIMIT sqlc.arg(row_limit)::bigint;
