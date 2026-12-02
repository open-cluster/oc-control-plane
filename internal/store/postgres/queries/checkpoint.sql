-- name: SaveAgentCheckpoint :execrows
INSERT INTO agent_checkpoint AS c (org_id, session_id, writer_execution_id, conversation_id, state)
VALUES (sqlc.arg(org_id), sqlc.arg(session_id), sqlc.arg(execution_id)::uuid, sqlc.narg(conversation_id), sqlc.arg(state)::jsonb)
ON CONFLICT (org_id, session_id, committed)
DO UPDATE SET state = excluded.state
 WHERE c.writer_execution_id = excluded.writer_execution_id;

-- name: RestoreAgentCheckpoint :one
SELECT state, writer_execution_id FROM agent_checkpoint
 WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id)
   AND (writer_execution_id = sqlc.arg(execution_id)::uuid OR (writer_execution_id IS NULL AND conversation_id = sqlc.narg(conversation_id)))
 ORDER BY writer_execution_id NULLS LAST LIMIT 1;

-- name: DeleteAgentSessionCheckpoint :exec
DELETE FROM agent_checkpoint WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: DeletePreviousConversationCheckpoint :exec
DELETE FROM agent_checkpoint previous WHERE previous.org_id = sqlc.arg(org_id)::uuid AND previous.conversation_id = sqlc.arg(conversation_id)::uuid
  AND previous.writer_execution_id IS NULL AND EXISTS (
      SELECT 1 FROM agent_checkpoint next WHERE next.org_id = sqlc.arg(org_id)::uuid AND next.session_id = sqlc.arg(session_id) AND next.writer_execution_id = sqlc.arg(execution_id)::uuid);

-- name: PromoteConversationCheckpoint :exec
UPDATE agent_checkpoint SET writer_execution_id = NULL, committed = true
WHERE org_id = sqlc.arg(org_id) AND session_id = sqlc.arg(session_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;

-- name: DeleteExecutionCheckpoint :exec
DELETE FROM agent_checkpoint WHERE org_id = sqlc.arg(org_id) AND writer_execution_id = sqlc.arg(execution_id)::uuid;
