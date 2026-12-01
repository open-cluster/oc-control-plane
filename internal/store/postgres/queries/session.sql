-- name: LockLocalPasswordForSignIn :one
SELECT c.password_hash
FROM local_password c JOIN app_user u USING (user_id)
WHERE c.user_id = sqlc.arg(user_id) AND u.issuer = sqlc.arg(issuer) AND u.disabled_at IS NULL
FOR SHARE OF c;

-- name: IssueSession :one
INSERT INTO session (credential_digest, user_id, created_at, expires_at)
SELECT sqlc.arg(credential_digest)::bytea, sqlc.arg(user_id)::uuid,
       started, started + sqlc.arg(idle_lifetime)::interval
FROM (SELECT date_trunc('second', clock_timestamp()) AS started) AS ts
RETURNING session_id, expires_at;

-- name: SessionByToken :one
SELECT s.session_id, s.user_id, s.expires_at,
       LEAST(s.expires_at, s.created_at + sqlc.arg(maximum_lifetime)::interval) <= clock_timestamp() AS expired,
       u.email, u.display_name, u.disabled_at
FROM session s JOIN app_user u ON u.user_id = s.user_id
WHERE s.credential_digest = sqlc.arg(credential_digest);

-- name: RefreshSession :one
WITH candidate AS MATERIALIZED (
	SELECT s.session_id
	FROM session s
	JOIN app_user u USING (user_id)
	JOIN organization_membership m USING (user_id)
	WHERE s.session_id = sqlc.arg(session_id) AND s.user_id = sqlc.arg(user_id) AND s.credential_digest = sqlc.arg(credential_digest)
	  AND m.org_id = sqlc.arg(org_id) AND u.disabled_at IS NULL
	  AND s.expires_at <= clock_timestamp() + sqlc.arg(renewal_window)::interval
	  AND s.expires_at < s.created_at + sqlc.arg(maximum_lifetime)::interval
	  AND s.expires_at > clock_timestamp()
	FOR NO KEY UPDATE OF s FOR SHARE OF u, m
), renewal AS MATERIALIZED (
	-- A session can expire while a competing writer holds the row.
	SELECT session_id, clock_timestamp() AS checked_at FROM candidate
)
UPDATE session s
SET expires_at = LEAST(date_trunc('second', r.checked_at) + sqlc.arg(idle_lifetime)::interval, s.created_at + sqlc.arg(maximum_lifetime)::interval)
FROM renewal r
WHERE s.session_id = r.session_id
  AND s.expires_at > r.checked_at
  AND s.expires_at < LEAST(date_trunc('second', r.checked_at) + sqlc.arg(idle_lifetime)::interval, s.created_at + sqlc.arg(maximum_lifetime)::interval)
RETURNING s.expires_at;

-- name: DeleteCurrentSession :execrows
DELETE FROM session
WHERE session_id = sqlc.arg(session_id) AND user_id = sqlc.arg(user_id);

-- name: PruneSessions :execrows
DELETE FROM session
WHERE session_id IN (
    SELECT session_id FROM session
    WHERE expires_at <= now()
    ORDER BY expires_at, session_id
    LIMIT 1000 FOR UPDATE SKIP LOCKED
);
