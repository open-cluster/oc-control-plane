ALTER TABLE agent_execution
    ADD COLUMN chat_input_tokens bigint CHECK (chat_input_tokens >= 0),
    ADD COLUMN chat_output_tokens bigint CHECK (chat_output_tokens >= 0);
