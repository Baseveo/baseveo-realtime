-- The changes of the tables in this publication are streamed to subscribers. It starts empty:
-- a project opts each table in with
--   ALTER PUBLICATION baseveo_realtime ADD TABLE public.notes;
-- A table already in a publication of the same name, created by hand, is kept.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_publication WHERE pubname = 'baseveo_realtime') THEN
        CREATE PUBLICATION baseveo_realtime;
    END IF;
END
$$;
