-- Older instances must stop before this migration. Their Slack turn opener
-- treats Messages without an Investigation as candidates for implicit admission.
WITH eligible AS (
    SELECT DISTINCT ON (m.org_id, m.conversation_id, m.provider_message_id)
           m.org_id, m.conversation_id, m.sequence, m.created_at
      FROM conversation_message m
      JOIN conversation c USING (org_id, conversation_id)
      JOIN slack_conversation s USING (org_id, conversation_id)
      JOIN slack_message_work w ON w.org_id = m.org_id AND w.conversation_id = m.conversation_id
          AND w.message_sequence = m.sequence AND w.integration_id = s.integration_id
      JOIN webhook_delivery d ON d.org_id = w.org_id AND d.delivery_id = w.delivery_id
          AND d.integration_id = w.integration_id
     WHERE c.source = 'slack' AND c.deleted_at IS NULL AND s.channel_id <> '' AND s.thread_ts <> ''
       AND m.role = 1 AND btrim(m.author_id) <> '' AND btrim(m.provider_message_id) <> ''
       AND m.investigation_id IS NULL AND m.client_message_id IS NULL
       AND (w.status IN (1, 2, 3, 5) OR (w.status = 4 AND EXISTS (
           SELECT 1 FROM integration i JOIN integration_installation installed USING (org_id, integration_id, provider)
           WHERE i.org_id = w.org_id AND i.integration_id = w.integration_id AND i.provider = 'slack'
             AND NOT i.disconnected AND i.verification_status = 'verified' AND i.verified_at IS NOT NULL)))
       AND NOT EXISTS (
           SELECT 1 FROM conversation_message prior
           LEFT JOIN agent_execution execution ON execution.org_id = prior.org_id
              AND execution.conversation_id = prior.conversation_id AND execution.message_sequence = prior.sequence
           WHERE prior.org_id = m.org_id AND prior.conversation_id = m.conversation_id AND prior.role = 1
             AND prior.provider_message_id = m.provider_message_id
             AND (prior.investigation_id IS NOT NULL OR execution.execution_id IS NOT NULL))
     ORDER BY m.org_id, m.conversation_id, m.provider_message_id, m.sequence
)
INSERT INTO agent_execution (org_id, execution_id, conversation_id, message_sequence, created_at)
SELECT org_id, gen_random_uuid(), conversation_id, sequence, created_at FROM eligible
ON CONFLICT (org_id, conversation_id, message_sequence) DO NOTHING;
