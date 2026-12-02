-- name: LinkAlertEventToIncident :exec
UPDATE alert_event
SET incident_id = sqlc.arg(incident_id)::uuid
WHERE org_id = sqlc.arg(org_id) AND alert_event_id = sqlc.arg(alert_event_id);

-- name: OpenIncident :one
INSERT INTO incident (incident_id, org_id, integration_id, grouping_key,
                      grouping_basis, title, status, first_seen_at, last_seen_at, updated_at)
VALUES (sqlc.arg(incident_id), sqlc.arg(org_id), sqlc.arg(integration_id),
        sqlc.arg(grouping_key), sqlc.arg(grouping_basis), sqlc.arg(title), 1,
        sqlc.arg(started_at), sqlc.arg(started_at), now())
ON CONFLICT (integration_id, grouping_key) WHERE status = 1
DO UPDATE SET updated_at = now()
WHERE incident.org_id = excluded.org_id
RETURNING incident_id, (xmax = 0)::boolean AS opened;

-- name: RefreshIncident :exec
UPDATE incident e
SET first_seen_at = counted.first_seen,
    last_seen_at = counted.last_seen,
    status = CASE WHEN counted.firing = 0 THEN 2 ELSE 1 END,
    resolved_at = CASE WHEN counted.firing = 0 THEN counted.resolved END,
    updated_at = now()
FROM (
    SELECT count(*) AS total,
           min(a.started_at) AS first_seen,
           max(greatest(a.started_at, coalesce(a.resolved_at, a.started_at))) AS last_seen,
           count(*) FILTER (WHERE a.status = 1) AS firing,
           max(a.resolved_at) AS resolved
    FROM alert_event a
    WHERE a.incident_id = sqlc.arg(incident_id)::uuid AND a.org_id = sqlc.arg(org_id)::uuid
) counted
WHERE e.incident_id = sqlc.arg(incident_id)::uuid
  AND e.org_id = sqlc.arg(org_id)::uuid AND counted.total > 0;

-- name: FindIncident :one
SELECT sqlc.embed(e), coalesce(i.name, '')::text AS integration_name,
       (SELECT count(*)::integer
        FROM alert_event a
        WHERE a.org_id = e.org_id AND a.incident_id = e.incident_id)::integer AS alert_event_count
FROM incident e
LEFT JOIN integration i ON i.org_id = e.org_id AND i.integration_id = e.integration_id
WHERE e.org_id = sqlc.arg(org_id) AND e.incident_id = sqlc.arg(incident_id);

-- name: IncidentExists :one
SELECT EXISTS (
    SELECT 1 FROM incident
    WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id)
);

-- name: ListIncidentAlertEvents :many
SELECT alert_event_id, title, summary, labels, status, started_at, resolved_at, received_at
FROM alert_event
WHERE org_id = sqlc.arg(org_id)::uuid AND incident_id = sqlc.arg(incident_id)::uuid
  AND (sqlc.narg(after_time)::timestamptz IS NULL
       OR (started_at, alert_event_id) > (sqlc.narg(after_time)::timestamptz, sqlc.narg(after_id)::uuid))
ORDER BY started_at, alert_event_id
LIMIT sqlc.arg(page_size);

-- name: LockIncidentsForMerge :many
SELECT incident_id, superseded_by
FROM incident
WHERE org_id = sqlc.arg(org_id)
  AND incident_id IN (sqlc.arg(absorbed_id), sqlc.arg(target_id))
ORDER BY incident_id
FOR UPDATE;

-- name: SupersedeIncident :exec
UPDATE incident
SET superseded_by = sqlc.arg(superseded_by)::uuid, superseded_at = now(),
    supersede_reason = sqlc.arg(supersede_reason), updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND incident_id = sqlc.arg(incident_id);

-- name: AlertEventIncident :one
SELECT incident_id
FROM alert_event
WHERE org_id = sqlc.arg(org_id) AND alert_event_id = sqlc.arg(alert_event_id);

-- name: ClaimWebhookDelivery :execrows
INSERT INTO webhook_delivery (delivery_id, org_id, integration_id, content_digest,
                              provider_identity, lifecycle_phase, truncated)
VALUES (sqlc.arg(delivery_id), sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(content_digest),
        sqlc.arg(provider_identity), sqlc.arg(lifecycle_phase), sqlc.arg(truncated)::bigint)
ON CONFLICT (integration_id, provider_identity, lifecycle_phase) DO NOTHING;

-- name: AcceptedWebhookContent :one
SELECT content_digest
FROM webhook_delivery
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id)
  AND provider_identity = sqlc.arg(provider_identity) AND lifecycle_phase = sqlc.arg(lifecycle_phase);

-- name: UpsertAlertEvent :one
INSERT INTO alert_event (alert_event_id, org_id, integration_id, source_key, status,
                         title, summary, labels, annotations, generator_url,
                         started_at, resolved_at, updated_at)
VALUES (sqlc.arg(alert_event_id), sqlc.arg(org_id), sqlc.arg(integration_id),
        sqlc.arg(source_key), sqlc.arg(status), sqlc.arg(title), sqlc.arg(summary),
        sqlc.arg(labels), sqlc.arg(annotations), sqlc.arg(generator_url),
        sqlc.arg(started_at), sqlc.narg(resolved_at), now())
ON CONFLICT (integration_id, source_key, started_at) DO UPDATE
SET status = excluded.status, title = excluded.title, summary = excluded.summary,
    labels = excluded.labels, annotations = excluded.annotations, generator_url = excluded.generator_url,
    resolved_at = excluded.resolved_at, updated_at = now()
WHERE alert_event.org_id = excluded.org_id AND alert_event.status = 1
RETURNING alert_event_id, (xmax = 0)::boolean AS inserted;
