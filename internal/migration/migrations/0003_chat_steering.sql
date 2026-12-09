ALTER TABLE conversation_message
    ADD COLUMN steering_execution_id uuid,
    ADD COLUMN steering_applied boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT conversation_message_steering_execution_fkey
        FOREIGN KEY (org_id, steering_execution_id) REFERENCES agent_execution(org_id, execution_id);

CREATE INDEX conversation_message_steering_idx
    ON conversation_message (org_id, conversation_id, steering_execution_id, sequence)
    WHERE steering_execution_id IS NOT NULL;
