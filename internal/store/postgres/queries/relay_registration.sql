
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
