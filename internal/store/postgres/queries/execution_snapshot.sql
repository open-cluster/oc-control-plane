-- name: GetChatExecutionSnapshot :one
SELECT e.execution_id, c.conversation_id, e.terminal_reason, (CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
                                     THEN 'queued' ELSE e.status END)::text AS status,
           coalesce(CASE WHEN (e.status = 'running' AND e.lease_expires_at > statement_timestamp()) AND EXISTS (
               SELECT 1 FROM conversation_message input_message
               JOIN organization_membership member ON member.org_id = input_message.org_id
               JOIN app_user person ON person.user_id = member.user_id
               WHERE input_message.org_id = e.org_id AND input_message.conversation_id = e.conversation_id
                 AND input_message.sequence = e.message_sequence AND input_message.role = 1
                 AND input_message.author_id = member.user_id::text AND member.role IN ('admin', 'editor')
                 AND person.disabled_at IS NULL) THEN e.lease_token END, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS live_lease_token,
           coalesce(e.chat_input_tokens, 0)::bigint AS input_tokens, coalesce(e.chat_output_tokens, 0)::bigint AS output_tokens,
           e.reply_format, coalesce(m.openui_lang, '')::text AS openui_lang,
           m.sequence AS message_sequence, m.text AS message_text, activity.tools::jsonb AS tools,
           (SELECT jsonb_build_object('role', member.role, 'occurrenceId', e.pending_input -> 'occurrenceId',
                                      'questions', e.pending_input -> 'questions')
                FROM conversation_message input_message
               JOIN organization_membership member ON member.org_id = input_message.org_id
               JOIN app_user person ON person.user_id = member.user_id
               JOIN session s ON s.user_id = person.user_id
               WHERE input_message.org_id = e.org_id AND input_message.conversation_id = e.conversation_id
                 AND input_message.sequence = e.message_sequence AND input_message.role = 1
                 AND input_message.author_id = sqlc.arg(viewer_id)::uuid::text AND member.user_id = sqlc.arg(viewer_id)
                 AND person.disabled_at IS NULL AND s.session_id = sqlc.arg(session_id)
                 AND LEAST(s.expires_at, s.created_at + sqlc.arg(session_lifetime)::interval) > statement_timestamp()
                 AND e.status = 'needs_input' AND e.pending_input IS NOT NULL)::jsonb AS pending_input,
           (SELECT count(*) + count(*) FILTER (WHERE steering_applied)
              FROM conversation_message steering
             WHERE steering.org_id = e.org_id AND steering.conversation_id = e.conversation_id
               AND steering.steering_execution_id = e.execution_id)::bigint AS steering_revision
      FROM agent_execution e
      JOIN conversation c ON c.org_id = e.org_id AND c.conversation_id = e.conversation_id
      LEFT JOIN conversation_message m ON m.org_id = c.org_id AND m.conversation_id = c.conversation_id
          AND m.sequence = e.reply_message_sequence AND m.role = 2 AND e.status = 'completed'
    CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
            'toolRunId', r.tool_run_id, 'tool', r.tool,
            'status', CASE WHEN r.outcome = 1 THEN 'succeeded'
                           WHEN r.active THEN 'running'
                           WHEN r.outcome IS NULL OR r.error = sqlc.arg(interrupted_reason)::text THEN 'interrupted'
                           ELSE 'failed' END,
            'startedAt', r.started_at, 'finishedAt', r.finished_at, 'truncated', r.truncated, 'modelClipped', r.model_clipped
        )) ORDER BY r.active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC), '[]'::jsonb) AS tools
        FROM (
            SELECT r.tool_run_id, r.tool, r.outcome, r.error, r.started_at, r.finished_at, r.truncated, r.model_clipped,
                   (r.outcome IS NULL AND (e.status = 'running' AND e.lease_expires_at > statement_timestamp())) AS active
            FROM investigation_tool_run r
            WHERE r.org_id = e.org_id AND r.execution_id = e.execution_id
            ORDER BY active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC LIMIT 32
        ) r
    ) activity
     WHERE e.org_id = sqlc.arg(org_id) AND e.conversation_id = sqlc.arg(conversation_id)::uuid AND e.execution_id = sqlc.arg(execution_id)
       AND c.source = 'web' AND c.deleted_at IS NULL;

-- name: GetInvestigationExecutionSnapshot :one
SELECT e.execution_id, coalesce(CASE WHEN c.source = 'web' AND c.deleted_at IS NULL THEN c.conversation_id END, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS conversation_id,
           i.investigation_id, coalesce(e.terminal_reason, '')::text AS terminal_reason,
           coalesce(i.spend_input_tokens, 0)::bigint AS input_tokens, coalesce(i.spend_output_tokens, 0)::bigint AS output_tokens,
           (CASE WHEN e.execution_id IS NOT NULL THEN CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
                                     THEN 'queued' ELSE e.status END
                ELSE CASE i.status WHEN 2 THEN 'completed' WHEN 3 THEN 'failed' WHEN 4 THEN 'cancelled'
                                   ELSE 'queued' END END)::text AS status,
           activity.tools::jsonb AS tools
      FROM investigation i
      LEFT JOIN agent_execution e ON e.org_id = i.org_id AND e.investigation_id = i.investigation_id
      LEFT JOIN conversation c ON c.org_id = i.org_id AND c.conversation_id = i.conversation_id
    CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
            'toolRunId', r.tool_run_id, 'tool', r.tool,
            'status', CASE WHEN r.outcome = 1 THEN 'succeeded'
                           WHEN r.active THEN 'running'
                           WHEN r.outcome IS NULL OR r.error = sqlc.arg(interrupted_reason)::text THEN 'interrupted'
                           ELSE 'failed' END,
            'startedAt', r.started_at, 'finishedAt', r.finished_at, 'truncated', r.truncated, 'modelClipped', r.model_clipped
        )) ORDER BY r.active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC), '[]'::jsonb) AS tools
        FROM (
            SELECT r.tool_run_id, r.tool, r.outcome, r.error, r.started_at, r.finished_at, r.truncated, r.model_clipped,
                   (r.outcome IS NULL AND (e.status = 'running' AND e.lease_expires_at > statement_timestamp())) AS active
            FROM investigation_tool_run r
            WHERE r.org_id = i.org_id
              AND (r.execution_id = e.execution_id OR r.investigation_id = i.investigation_id)
            ORDER BY active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC LIMIT 32
        ) r
    ) activity
     WHERE i.org_id = sqlc.arg(org_id) AND i.investigation_id = sqlc.arg(investigation_id) AND NOT EXISTS (
    SELECT 1
    FROM LATERAL (VALUES (i.org_id, i.conclusion))
        AS investigation_source(org_id, body)
    CROSS JOIN LATERAL (
        SELECT direct.conversation_id FROM (VALUES (i.conversation_id)) AS direct(conversation_id)
        UNION ALL
        SELECT related.conversation_id
        FROM jsonb_path_query(investigation_source.body, '$.**.investigationId') ref(value)
        JOIN investigation related ON related.org_id = investigation_source.org_id
          AND related.investigation_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        UNION ALL
        SELECT coalesce(owner_execution.conversation_id, owner_investigation.conversation_id)
        FROM jsonb_path_query(investigation_source.body, '$.**.toolRunId') ref(value)
        JOIN investigation_tool_run cited_run ON cited_run.org_id = investigation_source.org_id
          AND cited_run.tool_run_id = CASE WHEN pg_input_is_valid(ref.value #>> '{}', 'uuid')
              THEN (ref.value #>> '{}')::uuid END
        LEFT JOIN agent_execution owner_execution ON owner_execution.org_id = cited_run.org_id
          AND owner_execution.execution_id = cited_run.execution_id
        LEFT JOIN investigation owner_investigation ON owner_investigation.org_id = cited_run.org_id
          AND owner_investigation.investigation_id = coalesce(cited_run.investigation_id, owner_execution.investigation_id)
    ) cited
    JOIN conversation private ON private.org_id = investigation_source.org_id
      AND private.conversation_id = cited.conversation_id
    WHERE private.source = 'slack');

-- name: GetSlackReplyExecutionSnapshot :one
SELECT e.execution_id, delivery.conversation_id, e.investigation_id, e.terminal_reason,
           (CASE WHEN e.status = 'running' AND e.lease_expires_at <= statement_timestamp()
                                     THEN 'queued' ELSE e.status END)::text AS status,
           coalesce(CASE WHEN (e.status = 'running' AND e.lease_expires_at > statement_timestamp()) THEN e.lease_token END, '00000000-0000-0000-0000-000000000000'::uuid)::uuid AS live_lease_token,
           m.sequence AS message_sequence, m.text AS message_text,
           activity.tools::jsonb AS tools,
           CASE WHEN e.status = 'needs_input' THEN jsonb_build_object('occurrenceId', e.pending_input -> 'occurrenceId') END::jsonb AS pending_input
      FROM slack_reply delivery
      JOIN slack_conversation s USING (org_id, conversation_id)
      JOIN conversation c USING (org_id, conversation_id)
      JOIN integration provider ON provider.org_id = s.org_id AND provider.integration_id = s.integration_id
      JOIN integration_installation installed ON installed.org_id = provider.org_id
           AND installed.integration_id = provider.integration_id AND installed.provider = 'slack'
      JOIN agent_execution e ON e.org_id = delivery.org_id AND e.conversation_id = delivery.conversation_id
           AND e.execution_id = delivery.execution_id
      LEFT JOIN conversation_message m ON m.org_id = e.org_id AND m.conversation_id = e.conversation_id
           AND m.sequence = e.reply_message_sequence AND m.role = 2 AND e.status = 'completed'
    CROSS JOIN LATERAL (
        SELECT coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object(
            'toolRunId', r.tool_run_id, 'tool', r.tool,
            'status', CASE WHEN r.outcome = 1 THEN 'succeeded'
                           WHEN r.active THEN 'running'
                           WHEN r.outcome IS NULL OR r.error = sqlc.arg(interrupted_reason)::text THEN 'interrupted'
                           ELSE 'failed' END,
            'startedAt', r.started_at, 'finishedAt', r.finished_at, 'truncated', r.truncated, 'modelClipped', r.model_clipped
        )) ORDER BY r.active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC), '[]'::jsonb) AS tools
        FROM (
            SELECT r.tool_run_id, r.tool, r.outcome, r.error, r.started_at, r.finished_at, r.truncated, r.model_clipped,
                   (r.outcome IS NULL AND (e.status = 'running' AND e.lease_expires_at > statement_timestamp())) AS active
            FROM investigation_tool_run r
           WHERE r.org_id = e.org_id AND r.execution_id = e.execution_id
            ORDER BY active DESC NULLS LAST, greatest(r.started_at, r.finished_at) DESC, r.tool_run_id DESC LIMIT 32
        ) r
    ) activity
     WHERE delivery.org_id = sqlc.arg(org_id) AND delivery.reply_id = sqlc.arg(reply_id) AND delivery.lease_owner = sqlc.arg(claim_token)::uuid AND delivery.leased_until > clock_timestamp()
       AND c.source = 'slack' AND c.deleted_at IS NULL AND s.integration_id = sqlc.arg(integration_id) AND s.channel_id = sqlc.arg(channel_id) AND s.thread_ts = sqlc.arg(thread_ts)
       AND delivery.status = sqlc.arg(delivering_status) AND NOT provider.disconnected AND provider.verification_status = 'verified'
       AND provider.verified_at IS NOT NULL;
