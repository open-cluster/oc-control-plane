ALTER TABLE public.investigation
    ALTER COLUMN status DROP DEFAULT,
    ALTER COLUMN status DROP NOT NULL;

UPDATE public.investigation i
   SET status = NULL
  FROM public.agent_execution e
 WHERE e.org_id = i.org_id AND e.investigation_id = i.investigation_id;

COMMENT ON COLUMN public.investigation.status IS
    'Retained lifecycle for Investigations without an agent_execution row.';

DROP INDEX public.investigation_claimable_idx;
DROP INDEX public.investigation_one_running_per_conversation;
