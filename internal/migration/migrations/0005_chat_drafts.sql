ALTER TABLE agent_execution
    ADD COLUMN draft_id text NOT NULL DEFAULT '',
    DROP CONSTRAINT agent_execution_check3,
    ADD CONSTRAINT agent_execution_chat_draft_check
        CHECK (draft_text IS NULL OR (conversation_id IS NOT NULL AND status = 'running'));
