-- name: LastAcceptedDelivery :one
SELECT received_at
FROM webhook_delivery
WHERE org_id = sqlc.arg(org_id)
  AND integration_id = sqlc.arg(integration_id)
ORDER BY received_at DESC, delivery_id DESC
LIMIT 1;

-- name: CreateIntegration :one
INSERT INTO integration (
    integration_id, org_id, provider, name, configuration, relay_id,
    webhook_secret_digest, credential_sealed, verification_status, verified_at, verification_grants
) VALUES (
    sqlc.arg(integration_id), sqlc.arg(org_id), sqlc.arg(provider), sqlc.arg(name),
    sqlc.arg(configuration), sqlc.narg(relay_id), sqlc.narg(webhook_secret_digest),
    sqlc.narg(credential_sealed), sqlc.narg(verification_status),
    CASE WHEN sqlc.arg(verified)::boolean THEN now() END, sqlc.arg(verification_grants)
)
RETURNING *;

-- name: IntegrationByID :one
SELECT sqlc.embed(integration),
       (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation
FROM integration
WHERE integration.integration_id = sqlc.arg(integration_id);

-- name: IntegrationByOrganization :one
SELECT sqlc.embed(integration),
       (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation
FROM integration
WHERE integration.org_id = sqlc.arg(org_id) AND integration.integration_id = sqlc.arg(integration_id);

-- name: LockIntegration :one
SELECT sqlc.embed(integration),
       (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation
FROM integration
WHERE integration.org_id = sqlc.arg(org_id) AND integration.integration_id = sqlc.arg(integration_id)
FOR UPDATE;

-- name: UpdateIntegration :one
UPDATE integration
SET name = coalesce(sqlc.narg(name), name),
    configuration = coalesce(sqlc.narg(configuration), configuration),
    verification_status = CASE WHEN sqlc.arg(configuration_changed)::boolean THEN NULL ELSE verification_status END,
    verified_at = CASE WHEN sqlc.arg(configuration_changed)::boolean THEN NULL ELSE verified_at END,
    verification_grants = CASE WHEN sqlc.arg(configuration_changed)::boolean THEN '{}'::text[] ELSE verification_grants END
WHERE integration.org_id = sqlc.arg(org_id) AND integration.integration_id = sqlc.arg(integration_id)
RETURNING sqlc.embed(integration),
          (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation;

-- name: LockIntegrationForDisconnect :one
SELECT disconnected
FROM integration
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id)
FOR UPDATE;

-- name: MarkIntegrationDisconnected :exec
UPDATE integration
SET disconnected = true, credential_sealed = NULL, webhook_secret_digest = NULL,
    verification_status = NULL, verified_at = NULL, verification_grants = '{}'::text[]
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id);

-- name: DeleteIntegrationInstallation :exec
DELETE FROM integration_installation
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id);

-- name: CancelIntegrationRelayJobs :exec
UPDATE relay_job
SET status = CASE WHEN status = 0 THEN 4 ELSE status END,
    terminal_at = CASE WHEN status = 0 THEN now() ELSE terminal_at END,
    cancel_requested_at = coalesce(cancel_requested_at, now())
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id)
  AND status IN (0, 1);

-- name: FailDisconnectedSlackReplies :exec
UPDATE slack_reply reply
SET status = 4, lease_owner = NULL, leased_until = NULL,
    note = 'the integration is disconnected', updated_at = now()
FROM slack_conversation conversation
WHERE reply.org_id = sqlc.arg(org_id)
  AND conversation.org_id = reply.org_id
  AND conversation.conversation_id = reply.conversation_id
  AND conversation.integration_id = sqlc.arg(integration_id)
  AND reply.status IN (1, 2);

-- name: RotateIntegrationWebhookSecret :execrows
UPDATE integration
SET webhook_secret_digest = sqlc.arg(webhook_secret_digest)
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id)
  AND NOT disconnected AND webhook_secret_digest IS NOT NULL;

-- name: ReplaceIntegrationCredential :one
UPDATE integration
SET name = coalesce(sqlc.narg(name), name),
    configuration = coalesce(sqlc.narg(configuration), configuration),
    credential_sealed = sqlc.arg(credential_sealed),
    verification_status = sqlc.arg(verification_status),
    verified_at = CASE WHEN sqlc.arg(verification_status) = 'verified' THEN now() ELSE verified_at END,
    verification_grants = sqlc.arg(verification_grants)
WHERE integration.org_id = sqlc.arg(org_id) AND integration.integration_id = sqlc.arg(integration_id)
RETURNING sqlc.embed(integration),
          (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation;

-- name: RecordIntegrationVerification :one
UPDATE integration
SET verification_status = sqlc.arg(verification_status),
    verified_at = CASE WHEN sqlc.arg(verification_status) = 'verified' THEN now() ELSE verified_at END,
    verification_grants = sqlc.arg(verification_grants)
WHERE integration.org_id = sqlc.arg(org_id) AND integration.integration_id = sqlc.arg(integration_id)
RETURNING sqlc.embed(integration),
          (SELECT jsonb_build_object(
           'key', installed.installation_key,
           'providerActorId', installed.provider_actor_id)
    FROM integration_installation installed
    WHERE installed.org_id = integration.org_id
      AND installed.integration_id = integration.integration_id)::jsonb AS installation;

-- name: IntegrationRelayStatus :one
SELECT capabilities, last_seen_at, session_ended_at, revoked_at
FROM relay_registration
WHERE org_id = sqlc.arg(org_id) AND registration_id = sqlc.arg(registration_id);

-- name: LockActiveIntegration :one
SELECT disconnected
FROM integration
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id)
FOR SHARE;

-- name: CreateIntegrationInstallation :exec
INSERT INTO integration_installation (org_id, integration_id, provider, installation_key, provider_actor_id)
VALUES (sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(provider),
        sqlc.arg(installation_key), sqlc.narg(provider_actor_id));

-- name: ReplaceIntegrationInstallation :exec
INSERT INTO integration_installation (org_id, integration_id, provider, installation_key, provider_actor_id)
VALUES (sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(provider),
        sqlc.arg(installation_key), sqlc.narg(provider_actor_id))
ON CONFLICT (org_id, integration_id) DO UPDATE
SET provider = excluded.provider, installation_key = excluded.installation_key,
    provider_actor_id = excluded.provider_actor_id;

-- name: FindIntegrationInstallation :one
SELECT org_id, integration_id, installation_key, provider_actor_id
FROM integration_installation
WHERE provider = sqlc.arg(provider) AND installation_key = sqlc.arg(installation_key);

-- name: ClearExpiredConnectFlows :exec
DELETE FROM integration_connect_flow
WHERE expires_at <= now();

-- name: CreateConnectFlow :exec
INSERT INTO integration_connect_flow (org_id, provider, principal, state_digest, return_to, expires_at)
VALUES (sqlc.arg(org_id), sqlc.arg(provider), sqlc.arg(principal), sqlc.arg(state_digest),
        sqlc.arg(return_to), sqlc.arg(expires_at));

-- name: RedeemConnectFlow :one
DELETE FROM integration_connect_flow
WHERE state_digest = sqlc.arg(state_digest) AND expires_at > now()
RETURNING org_id, provider, principal, return_to, expires_at;

-- name: ListIntegrationCredentialChecks :many
SELECT i.integration_id, i.credential_sealed
FROM organization o
JOIN integration i ON i.org_id = o.org_id
WHERE octet_length(i.credential_sealed) > 0
  AND i.integration_id >= coalesce(sqlc.narg(after_id)::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
  AND i.integration_id IS DISTINCT FROM sqlc.narg(after_id)::uuid
ORDER BY i.integration_id
LIMIT sqlc.arg(page_size)::bigint;
