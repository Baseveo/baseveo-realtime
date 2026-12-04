-- Roles every API request runs as. They cannot log in: services connect as the database
-- owner and switch to one of them for the length of each transaction.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'anon') THEN
        CREATE ROLE anon NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'authenticated') THEN
        CREATE ROLE authenticated NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'service_role') THEN
        CREATE ROLE service_role NOLOGIN BYPASSRLS;
    END IF;
END
$$;

GRANT anon, authenticated, service_role TO CURRENT_USER;

-- Helpers for row-level security policies, for example:
--   CREATE POLICY own_rows ON todos USING (owner = baseveo.user_id());
CREATE SCHEMA IF NOT EXISTS baseveo;
GRANT USAGE ON SCHEMA baseveo TO anon, authenticated, service_role;

CREATE OR REPLACE FUNCTION baseveo.user_id() RETURNS uuid
    LANGUAGE sql STABLE
    AS $$ SELECT nullif(current_setting('request.user_id', true), '')::uuid $$;

CREATE OR REPLACE FUNCTION baseveo.role() RETURNS text
    LANGUAGE sql STABLE
    AS $$ SELECT nullif(current_setting('request.role', true), '') $$;

GRANT EXECUTE ON FUNCTION baseveo.user_id(), baseveo.role() TO anon, authenticated, service_role;
