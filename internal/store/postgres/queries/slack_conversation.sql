-- name: LockSlackIntegration :one
SELECT disconnected, coalesce(verification_status = 'verified' AND verified_at IS NOT NULL, false)::boolean AS verified
FROM integration
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id) AND provider = 'slack'
FOR SHARE;

-- name: SlackInstallationForBinding :one
SELECT installation_key, coalesce(provider_actor_id, '')::text AS actor
FROM integration_installation
WHERE org_id = sqlc.arg(org_id) AND integration_id = sqlc.arg(integration_id) AND provider = 'slack';

-- name: RecordSlackDelivery :execrows
INSERT INTO webhook_delivery (delivery_id, org_id, integration_id, content_digest, provider_identity, lifecycle_phase)
VALUES (gen_random_uuid(), sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(content_digest)::bytea,
        encode(sqlc.arg(content_digest)::bytea, 'hex'), '')
ON CONFLICT (integration_id, provider_identity, lifecycle_phase) DO NOTHING;

-- name: SlackMessageAlreadyRecorded :one
SELECT EXISTS (
    SELECT 1 FROM conversation_message
    WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id)
      AND role = 1 AND provider_message_id = sqlc.arg(provider_message_id)
)::boolean AS already_recorded;

-- name: BoundSlackConversation :one
SELECT s.conversation_id
FROM slack_conversation s
JOIN conversation c USING (org_id, conversation_id)
WHERE s.org_id = sqlc.arg(org_id) AND s.integration_id = sqlc.arg(integration_id)
  AND s.channel_id = sqlc.arg(channel_id) AND s.thread_ts = sqlc.arg(thread_ts)
  AND c.source = 'slack' AND c.deleted_at IS NULL;

-- name: OpenSlackConversation :exec
INSERT INTO conversation (conversation_id, org_id, source, title, created_by)
VALUES (sqlc.arg(conversation_id), sqlc.arg(org_id), 'slack', sqlc.arg(title), sqlc.arg(created_by));

-- name: BindSlackConversation :exec
INSERT INTO slack_conversation (conversation_id, org_id, integration_id, channel_id, thread_ts)
VALUES (sqlc.arg(conversation_id), sqlc.arg(org_id), sqlc.arg(integration_id), sqlc.arg(channel_id), sqlc.arg(thread_ts));
