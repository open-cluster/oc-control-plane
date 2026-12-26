ALTER TABLE agent_execution
    ADD COLUMN allowance_seconds integer CHECK (allowance_seconds > 0),
    ADD COLUMN max_iterations integer CHECK (max_iterations > 0),
    ADD COLUMN chat_input_tokens bigint CHECK (chat_input_tokens >= 0),
    ADD COLUMN chat_output_tokens bigint CHECK (chat_output_tokens >= 0);

-- Keep the original policy for work that started before this upgrade.
UPDATE agent_execution SET allowance_seconds = 1800, max_iterations = 20
WHERE started_at IS NOT NULL AND status IN ('running', 'queued', 'needs_input');
