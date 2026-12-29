-- name: SetConversationPreferences :exec
INSERT INTO conversation_preference (org_id, user_id, conversation_id, pinned, archived)
VALUES (sqlc.arg(org_id), sqlc.arg(user_id), sqlc.arg(conversation_id),
        coalesce(sqlc.narg(pinned)::boolean, false), coalesce(sqlc.narg(archived)::boolean, false))
ON CONFLICT (org_id, user_id, conversation_id) DO UPDATE SET
    pinned = coalesce(sqlc.narg(pinned)::boolean, conversation_preference.pinned),
    archived = coalesce(sqlc.narg(archived)::boolean, conversation_preference.archived);

-- name: ClearEmptyConversationPreferences :exec
DELETE FROM conversation_preference
WHERE org_id = sqlc.arg(org_id) AND user_id = sqlc.arg(user_id)
  AND conversation_id = sqlc.arg(conversation_id) AND NOT pinned AND NOT archived;

-- name: DeleteConversationPreferences :exec
DELETE FROM conversation_preference
WHERE org_id = sqlc.arg(org_id) AND conversation_id = sqlc.arg(conversation_id);
