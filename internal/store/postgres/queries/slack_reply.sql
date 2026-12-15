-- name: ClaimSlackReplies :many
WITH claimed AS (
    UPDATE slack_reply AS target
    SET status = sqlc.arg(delivering_status),
        lease_owner = gen_random_uuid(),
        leased_until = now() + sqlc.arg(lease_duration)::text::interval,
        updated_at = now()
    WHERE target.status IN (sqlc.arg(pending_status), sqlc.arg(delivering_status))
      AND (target.org_id, target.reply_id) IN (
          SELECT candidate.org_id, candidate.reply_id
          FROM slack_reply AS candidate
          WHERE candidate.status IN (sqlc.arg(pending_status), sqlc.arg(delivering_status))
            AND candidate.next_attempt_at <= now()
            AND EXISTS (
                SELECT 1
                FROM slack_conversation conversation
                JOIN integration ON integration.org_id = conversation.org_id
                   AND integration.integration_id = conversation.integration_id
                WHERE conversation.org_id = candidate.org_id
                  AND conversation.conversation_id = candidate.conversation_id
                  AND NOT integration.disconnected AND integration.verification_status = 'verified'
                  AND integration.verified_at IS NOT NULL
                  AND EXISTS (
                      SELECT 1
                      FROM integration_installation installed
                      WHERE installed.org_id = integration.org_id
                        AND installed.integration_id = integration.integration_id
                        AND installed.provider = 'slack'
                  )
            )
            AND (candidate.leased_until IS NULL OR candidate.leased_until < now())
          ORDER BY candidate.next_attempt_at, candidate.reply_id
          LIMIT sqlc.arg(batch_size)::bigint
          FOR UPDATE SKIP LOCKED
      )
    RETURNING reply_id, org_id, conversation_id,
              stream_ts, attempts, lease_owner, leased_until, delivered_digest, posting_started
)
SELECT c.reply_id, c.org_id, s.integration_id,
       s.channel_id, s.thread_ts, c.stream_ts,
       c.attempts, c.lease_owner, c.leased_until, c.delivered_digest, c.posting_started
FROM claimed c
JOIN slack_conversation s ON s.org_id = c.org_id AND s.conversation_id = c.conversation_id;

-- name: BeginSlackReplyPost :execrows
UPDATE slack_reply
SET posting_started = true, updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id) AND stream_ts = '' AND NOT posting_started;

-- name: AdvanceSlackReply :execrows
UPDATE slack_reply
SET stream_ts = sqlc.arg(message_ts)::text, delivered_digest = sqlc.arg(delivered_digest),
    posting_started = false, attempts = 0, note = '', updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id) AND sqlc.arg(message_ts)::text <> ''
  AND (stream_ts = sqlc.arg(message_ts)::text OR (stream_ts = '' AND posting_started));

-- name: CompleteSlackReply :execrows
UPDATE slack_reply
SET status = sqlc.arg(delivered_status), leased_until = NULL, lease_owner = NULL, updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id) AND stream_ts <> '' AND delivered_digest IS NOT NULL;

-- name: RetrySlackReply :exec
UPDATE slack_reply
SET status = sqlc.arg(status), attempts = attempts + 1, posting_started = false,
    next_attempt_at = sqlc.arg(next_attempt_at), note = sqlc.arg(note),
    leased_until = NULL, lease_owner = NULL, updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id);

-- name: ReleaseSlackReply :exec
UPDATE slack_reply
SET status = sqlc.arg(pending_status), lease_owner = NULL, leased_until = NULL,
    next_attempt_at = sqlc.arg(next_attempt_at), updated_at = now()
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id);

-- name: LockSlackReply :one
SELECT reply_id
FROM slack_reply
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id)
FOR UPDATE;

-- name: SlackReplyClaimIsCurrent :one
SELECT coalesce(status = sqlc.arg(delivering_status) AND lease_owner = sqlc.arg(lease_owner)::uuid
       AND leased_until > clock_timestamp(), false)::boolean AS owned
FROM slack_reply
WHERE org_id = sqlc.arg(org_id) AND reply_id = sqlc.arg(reply_id);
