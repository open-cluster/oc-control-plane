-- name: StageAttachment :execrows
INSERT INTO attachment (org_id, attachment_id, uploader_id, filename, media_type, size_bytes, content, storage_location, ready)
SELECT sqlc.arg(org_id)::uuid, sqlc.arg(attachment_id)::uuid, sqlc.arg(uploader_id)::uuid,
       sqlc.arg(filename)::text, sqlc.arg(media_type)::text, sqlc.arg(size_bytes)::bigint,
       sqlc.narg(content)::bytea, sqlc.arg(storage_location)::text, sqlc.arg(storage_location)::text = ''
WHERE (SELECT count(*) FROM attachment
       WHERE org_id = sqlc.arg(org_id) AND uploader_id = sqlc.arg(uploader_id)
         AND conversation_id IS NULL AND expires_at > now()) < sqlc.arg(max_staged)::integer;

-- name: CompleteAttachment :execrows
UPDATE attachment SET ready = true
WHERE org_id = $1 AND attachment_id = $2 AND uploader_id = $3
  AND NOT ready AND conversation_id IS NULL AND expires_at > clock_timestamp();

-- name: RemoveAttachment :execrows
UPDATE attachment SET expires_at = now()
WHERE org_id = $1 AND attachment_id = $2 AND uploader_id = $3
  AND ready AND conversation_id IS NULL AND expires_at > clock_timestamp();

-- name: AssociateAttachments :many
UPDATE attachment SET conversation_id = sqlc.arg(chat)::uuid, message_sequence = sqlc.arg(seq)::bigint,
    position = array_position(sqlc.arg(ids)::uuid[], attachment_id), expires_at = NULL
WHERE org_id = sqlc.arg(org_id) AND uploader_id = sqlc.arg(uploader_id)
  AND attachment_id = ANY(sqlc.arg(ids)::uuid[]) AND ready
  AND conversation_id IS NULL AND expires_at > clock_timestamp()
RETURNING attachment_id, filename, media_type, size_bytes, position::integer AS ordinal;

-- name: MessageAttachments :many
SELECT attachment_id, filename, media_type, size_bytes FROM attachment
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(chat)::uuid
  AND message_sequence = sqlc.arg(seq)::bigint AND expires_at IS NULL
ORDER BY position;

-- name: ExpireConversationAttachments :exec
UPDATE attachment SET expires_at = now()
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(chat)::uuid;

-- name: DownloadAttachment :one
SELECT a.filename, a.media_type, a.size_bytes, a.storage_location, a.content
FROM attachment a
LEFT JOIN conversation c USING (org_id, conversation_id)
WHERE a.org_id = sqlc.arg(org_id) AND a.attachment_id = sqlc.arg(attachment_id)
  AND a.ready AND (
    (a.conversation_id IS NULL AND a.uploader_id = sqlc.arg(uploader_id) AND a.expires_at > clock_timestamp())
    OR (a.expires_at IS NULL AND c.source = 'web' AND c.deleted_at IS NULL)
  );

-- name: ChatAttachments :many
SELECT a.attachment_id, a.filename, a.media_type, a.size_bytes, a.storage_location, a.content,
       a.message_sequence::bigint AS sequence
FROM attachment a
JOIN conversation c USING (org_id, conversation_id)
WHERE a.org_id = sqlc.arg(org_id) AND a.conversation_id = sqlc.arg(chat)::uuid
  AND c.source = 'web' AND c.deleted_at IS NULL AND a.expires_at IS NULL
  AND (a.message_sequence = ANY(sqlc.arg(sequences)::bigint[])
       OR a.attachment_id = ANY(sqlc.arg(ids)::uuid[]))
ORDER BY a.message_sequence, a.position;

-- name: ExpiredAttachments :many
SELECT org_id, attachment_id, storage_location, expires_at::timestamptz AS expiry
FROM attachment
WHERE expires_at <= least(now(), sqlc.arg(cutoff)::timestamptz)
  AND (expires_at, org_id, attachment_id) >
      (sqlc.arg(after_expiry)::timestamptz, sqlc.arg(after_org)::uuid, sqlc.arg(after_id)::uuid)
-- Skip in-flight associations. Once locked and confirmed expired, a row
-- cannot pass the expiry predicate for a new association.
ORDER BY expires_at, org_id, attachment_id LIMIT 100 FOR UPDATE SKIP LOCKED;

-- name: ForgetAttachments :exec
DELETE FROM attachment
WHERE org_id = sqlc.arg(org_id) AND attachment_id = ANY(sqlc.arg(ids)::uuid[])
  AND expires_at <= sqlc.arg(cutoff)::timestamptz;
