ALTER TABLE agent_execution
    ADD COLUMN attachment_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN retry_at timestamptz,
    ADD COLUMN terminal_reason text NOT NULL DEFAULT '';
