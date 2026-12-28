ALTER TABLE investigation_tool_run
    DROP CONSTRAINT investigation_tool_run_observation_bound,
    ADD CONSTRAINT investigation_tool_run_observation_bound CHECK (octet_length(observation_text) <= 262144) NOT VALID;
