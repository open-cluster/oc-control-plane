CREATE INDEX agent_execution_waiting
    ON public.agent_execution (created_at, execution_id) WHERE status = 'needs_input';
