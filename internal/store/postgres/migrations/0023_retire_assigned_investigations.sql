LOCK TABLE public.investigation, public.agent_execution, public.slack_reply IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM public.investigation i
        LEFT JOIN public.agent_execution e USING (org_id, investigation_id)
        WHERE i.turn IS NOT NULL
          AND (i.status = 1 OR e.status IN ('queued', 'running', 'needs_input'))
    ) THEN
        RAISE EXCEPTION 'legacy assigned Investigations must drain before retiring assigned execution';
    END IF;
    IF EXISTS (
        SELECT 1 FROM public.slack_reply
        WHERE investigation_id IS NOT NULL
          AND (status IN (1, 2) OR (status = 4 AND native AND stream_ts <> ''))
    ) THEN
        RAISE EXCEPTION 'legacy Slack replies must drain before retiring Investigation delivery';
    END IF;
END $$;

DELETE FROM public.agent_checkpoint cp USING public.conversation c
WHERE cp.committed AND c.source = 'slack'
  AND (c.org_id, c.conversation_id) = (cp.org_id, cp.conversation_id)
  AND NOT EXISTS (
      SELECT 1 FROM public.agent_execution e
      WHERE (e.org_id, e.conversation_id) = (cp.org_id, cp.conversation_id)
        AND e.status = 'completed'
  );

ALTER TABLE public.slack_reply DROP COLUMN native;
DROP INDEX public.conversation_message_queued_idx;
