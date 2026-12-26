-- name: ListChatActivity :many
SELECT e.message_sequence::bigint AS sequence, e.execution_id, e.terminal_reason,
       (CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
             THEN 'queued' ELSE e.status END)::text AS status,
       coalesce(r.tool_run_id, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS run_id,
       coalesce(r.tool, '')::text AS tool, r.started_at, r.finished_at,
       coalesce(r.truncated, false)::boolean AS truncated, coalesce(r.model_clipped,false)::boolean AS model_clipped,
       (CASE WHEN r.outcome = 1 THEN 'succeeded'
             WHEN r.outcome IS NULL AND e.status = 'running' AND e.lease_expires_at > statement_timestamp() THEN 'running'
             WHEN r.outcome IS NULL OR r.error = sqlc.arg(interrupted_reason)::text THEN 'interrupted'
             ELSE 'failed' END)::text AS outcome
FROM agent_execution e
JOIN conversation c ON c.org_id = e.org_id AND c.conversation_id = e.conversation_id
LEFT JOIN investigation_tool_run r ON r.org_id = e.org_id AND r.execution_id = e.execution_id
WHERE e.org_id = sqlc.arg(org_id) AND e.conversation_id = sqlc.arg(conversation_id)::uuid
  AND c.source = 'web' AND c.deleted_at IS NULL
  AND (e.message_sequence, coalesce(r.tool_run_id, '00000000-0000-0000-0000-000000000000'::uuid))
      > (sqlc.arg(after_sequence)::bigint, sqlc.arg(after_run)::uuid)
ORDER BY e.message_sequence, run_id
LIMIT sqlc.arg(row_limit)::integer;
