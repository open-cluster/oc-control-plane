-- name: OpenRelayInventoryScopes :many
WITH served AS (
    SELECT integration_id
      FROM integration
     WHERE org_id = sqlc.arg(org_id)
       AND relay_id = sqlc.arg(registration_id)::uuid
       -- A Relay watches Kubernetes Integrations.
       AND provider = 'kubernetes'
       AND NOT disconnected
     FOR SHARE
)
INSERT INTO change_scope
    (integration_id, org_id, requested_interval_seconds, updated_at)
SELECT integration_id, sqlc.arg(org_id), sqlc.arg(interval_seconds)::bigint::integer, now() FROM served
ON CONFLICT (integration_id) DO UPDATE
    SET requested_interval_seconds = EXCLUDED.requested_interval_seconds,
        -- The revision moves exactly when the request changed, so a delta or a
        -- freshness stamp can say which request it answered and "monotonic" stays
        -- a true statement rather than a constant one.
        policy_revision = change_scope.policy_revision
            + CASE WHEN change_scope.requested_interval_seconds
                        <> EXCLUDED.requested_interval_seconds THEN 1 ELSE 0 END,
        updated_at = now()
RETURNING integration_id, policy_revision, requested_interval_seconds;

-- name: LockRelayInventoryIntegration :one
SELECT TRUE::boolean AS served
  FROM integration
 WHERE integration_id = sqlc.arg(integration_id)
   AND org_id = sqlc.arg(org_id)
   AND relay_id = sqlc.arg(registration_id)::uuid
   AND NOT disconnected FOR SHARE;

-- name: RecordRelayChangeEvent :execrows
INSERT INTO change_event
    (org_id, integration_id, namespace, object_kind,
     object_name, object_uid, observed_revision, change_kind, observed_at, fields)
VALUES (sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(namespace), sqlc.arg(object_kind), sqlc.arg(object_name), sqlc.arg(object_uid), sqlc.arg(observed_revision), sqlc.arg(change_kind), sqlc.arg(observed_at), sqlc.arg(fields))
ON CONFLICT (integration_id, object_uid, observed_revision) DO NOTHING;

-- name: AdvanceRelayInventoryBaseline :exec
UPDATE change_scope
   SET covered_since = CASE
           WHEN covered_since IS NULL
             OR sqlc.arg(inserted)::bigint > 0
             OR last_confirmed_at IS NULL
             OR sqlc.arg(observed_at)::timestamptz - last_confirmed_at >
                    make_interval(secs => requested_interval_seconds * 2)
           THEN sqlc.arg(observed_at)::timestamptz
           ELSE covered_since
       END,
       baseline_at = GREATEST(coalesce(baseline_at, sqlc.arg(observed_at)), sqlc.arg(observed_at)),
       last_confirmed_at = GREATEST(coalesce(last_confirmed_at, sqlc.arg(observed_at)), sqlc.arg(observed_at)),
       policy_revision = GREATEST(policy_revision, sqlc.arg(policy_revision)),
       updated_at = now()
 WHERE integration_id = sqlc.arg(integration_id) AND org_id = sqlc.arg(org_id);

-- name: AdvanceRelayInventoryDelta :exec
UPDATE change_scope
   SET last_confirmed_at = GREATEST(coalesce(last_confirmed_at, sqlc.arg(observed_at)::timestamptz), sqlc.arg(observed_at)::timestamptz),
       updated_at = now()
 WHERE integration_id = sqlc.arg(integration_id) AND org_id = sqlc.arg(org_id);

-- name: RecordRelayInventoryFreshness :exec
UPDATE change_scope AS scope
SET last_confirmed_at = GREATEST(coalesce(scope.last_confirmed_at, sqlc.narg(confirmed_at)::timestamptz),
                                coalesce(sqlc.narg(confirmed_at)::timestamptz, scope.last_confirmed_at)),
    faulted = sqlc.arg(faulted),
    truncated = sqlc.arg(truncated),
    updated_at = now()
WHERE scope.integration_id = sqlc.arg(integration_id)
  AND scope.org_id = sqlc.arg(org_id)
  AND scope.integration_id IN (
      SELECT i.integration_id FROM integration i
      WHERE i.org_id = sqlc.arg(org_id) AND i.relay_id = sqlc.arg(registration_id)::uuid
  );

-- name: PruneRelayInventoryChanges :execrows
DELETE FROM change_event AS target
WHERE target.change_event_id IN (
    SELECT event.change_event_id
    FROM change_event event
    WHERE event.received_at < sqlc.arg(before_at)::timestamptz
    ORDER BY event.received_at, event.change_event_id
    LIMIT sqlc.arg(row_limit)::bigint
);

-- name: ListWorkloadInventory :many
SELECT latest.integration_id AS workload_integration_id, scope.covered_since, scope.last_confirmed_at,
       scope.faulted, scope.truncated, latest.namespace, latest.object_kind, latest.object_name
FROM (
    SELECT DISTINCT ON (event.integration_id, event.namespace, event.object_kind, event.object_name)
           event.integration_id, event.namespace, event.object_kind, event.object_name, event.change_kind
    FROM change_event event
    WHERE event.org_id = sqlc.arg(org_id)
      AND event.object_kind IN (sqlc.arg(deployment), sqlc.arg(stateful_set), sqlc.arg(daemon_set))
    ORDER BY event.integration_id, event.namespace, event.object_kind, event.object_name,
             event.observed_at DESC, event.change_event_id DESC
) latest
JOIN change_scope scope ON scope.org_id = sqlc.arg(org_id) AND scope.integration_id = latest.integration_id
WHERE change_kind <> sqlc.arg(deleted_kind)::smallint
ORDER BY namespace, object_name, workload_integration_id
LIMIT sqlc.arg(row_limit)::bigint;
