-- name: StageAttachment :execrows
INSERT INTO attachment (org_id, attachment_id, uploader_id, filename, media_type, size_bytes)
SELECT sqlc.arg(org_id)::uuid, sqlc.arg(attachment_id)::uuid, sqlc.arg(uploader_id)::uuid,
       sqlc.arg(filename)::text, sqlc.arg(media_type)::text, sqlc.arg(size_bytes)::bigint
WHERE (SELECT count(*) FROM attachment
       WHERE org_id = sqlc.arg(org_id) AND uploader_id = sqlc.arg(uploader_id)
         AND conversation_id IS NULL AND expires_at > now()) < sqlc.arg(max_staged)::integer;

-- name: CompleteAttachment :execrows
UPDATE attachment SET ready = true
WHERE org_id = $1 AND attachment_id = $2 AND uploader_id = $3
  AND NOT ready AND conversation_id IS NULL AND expires_at > clock_timestamp();

-- name: RemoveAttachment :execrows
UPDATE attachment SET expires_at = now()
WHERE org_id = $1 AND attachment_id = $2 AND uploader_id = $3 AND conversation_id IS NULL;

-- name: AssociateAttachments :execrows
UPDATE attachment SET conversation_id = sqlc.arg(chat)::uuid, message_sequence = sqlc.arg(seq)::bigint,
    position = array_position(sqlc.arg(ids)::uuid[], attachment_id), expires_at = NULL
WHERE org_id = sqlc.arg(org_id) AND uploader_id = sqlc.arg(uploader_id)
  AND attachment_id = ANY(sqlc.arg(ids)::uuid[]) AND ready
  AND conversation_id IS NULL AND expires_at > clock_timestamp();

-- name: ExpireConversationAttachments :exec
UPDATE attachment SET expires_at = now()
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(chat)::uuid;

-- name: ExpiredAttachments :many
SELECT org_id, attachment_id FROM attachment
WHERE expires_at <= now()
ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED;

-- name: ForgetAttachment :exec
DELETE FROM attachment WHERE org_id = $1 AND attachment_id = $2 AND expires_at <= now();
