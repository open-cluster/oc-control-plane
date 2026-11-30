ALTER TABLE agent_execution ADD UNIQUE (org_id, execution_id, conversation_id);

ALTER TABLE slack_reply ADD COLUMN reply_id uuid,
    ADD COLUMN execution_id uuid,
    ADD COLUMN delivered_digest bytea,
    ADD COLUMN posting_started boolean NOT NULL DEFAULT false;

-- The old worker did not distinguish a rejected post from a lost response.
UPDATE slack_reply SET reply_id = investigation_id,
    posting_started = (stream_ts = '' AND (status = 2 OR (status = 1 AND note IN (
        'slack would not open the reply', 'slack delivery exceeded its attempt deadline'))));

ALTER TABLE slack_reply DROP CONSTRAINT slack_reply_pkey;

ALTER TABLE slack_reply ALTER COLUMN reply_id SET NOT NULL,
    ALTER COLUMN investigation_id DROP NOT NULL,
    DROP COLUMN last_sequence,
    ADD PRIMARY KEY (org_id, reply_id),
    ADD FOREIGN KEY (org_id, execution_id, conversation_id)
        REFERENCES agent_execution (org_id, execution_id, conversation_id),
    ADD CHECK ((investigation_id IS NULL) <> (execution_id IS NULL)),
    ADD CHECK (reply_id = coalesce(execution_id, investigation_id));

-- Snapshot the owed legacy deliveries once. New Slack Messages now own Chat executions.
INSERT INTO slack_reply (org_id, reply_id, investigation_id, conversation_id, status, note, updated_at)
SELECT i.org_id, i.investigation_id, i.investigation_id, i.conversation_id,
       CASE WHEN provider.disconnected THEN 4 ELSE 1 END,
       CASE WHEN provider.disconnected THEN 'the integration is disconnected' ELSE '' END, now()
FROM investigation i
JOIN slack_conversation s USING (org_id, conversation_id)
JOIN integration provider ON provider.org_id = s.org_id AND provider.integration_id = s.integration_id
WHERE i.turn IS NOT NULL
ON CONFLICT (org_id, reply_id) DO NOTHING;

INSERT INTO slack_reply (org_id, reply_id, execution_id, conversation_id, status, note, updated_at)
SELECT e.org_id, e.execution_id, e.execution_id, e.conversation_id,
       CASE WHEN provider.disconnected THEN 4 ELSE 1 END,
       CASE WHEN provider.disconnected THEN 'the integration is disconnected' ELSE '' END, now()
FROM agent_execution e
JOIN slack_conversation s USING (org_id, conversation_id)
JOIN conversation c USING (org_id, conversation_id)
JOIN integration provider ON provider.org_id = s.org_id AND provider.integration_id = s.integration_id
WHERE c.source = 'slack' AND c.deleted_at IS NULL
ON CONFLICT (org_id, reply_id) DO NOTHING;

DROP INDEX slack_reply_due;
CREATE INDEX slack_reply_due ON slack_reply (next_attempt_at, reply_id) WHERE status IN (1, 2);
