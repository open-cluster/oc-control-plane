LOCK TABLE public.investigation IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.investigation WHERE status = 1 AND lease_worker <> '') THEN
        RAISE EXCEPTION 'legacy Investigation leases must drain before removing Investigation lease columns';
    END IF;
END $$;

ALTER TABLE public.investigation
    DROP COLUMN lease_worker,
    DROP COLUMN lease_token,
    DROP COLUMN lease_expires_at;
