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

-- Metadata of the caller's access token, '{}' without one. Only app_metadata, which service_role
-- alone writes, may decide access: the user writes user_metadata as they like.
CREATE OR REPLACE FUNCTION baseveo.user_metadata() RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$ SELECT coalesce(nullif(current_setting('request.user_metadata', true), '')::jsonb, '{}'::jsonb) $$;

CREATE OR REPLACE FUNCTION baseveo.app_metadata() RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$ SELECT coalesce(nullif(current_setting('request.app_metadata', true), '')::jsonb, '{}'::jsonb) $$;

-- Every claim of the caller's access token, '{}' without one (decision 0023).
CREATE OR REPLACE FUNCTION baseveo.jwt() RETURNS jsonb
    LANGUAGE sql STABLE
    AS $$ SELECT coalesce(nullif(current_setting('request.claims', true), '')::jsonb, '{}'::jsonb) $$;

-- Authenticator assurance level of the caller's session: aal1, or aal2 after a second factor.
-- Null without a token, and aal1 for tokens issued before the claim existed.
CREATE OR REPLACE FUNCTION baseveo.aal() RETURNS text
    LANGUAGE sql STABLE
    AS $$ SELECT CASE WHEN baseveo.jwt() = '{}'::jsonb THEN NULL ELSE coalesce(baseveo.jwt()->>'aal', 'aal1') END $$;

-- True for a user who signed in anonymously and has not given an address yet.
CREATE OR REPLACE FUNCTION baseveo.is_anonymous() RETURNS boolean
    LANGUAGE sql STABLE
    AS $$ SELECT coalesce((baseveo.jwt()->>'is_anonymous')::boolean, false) $$;

GRANT EXECUTE ON FUNCTION baseveo.user_id(), baseveo.role(), baseveo.user_metadata(), baseveo.app_metadata(),
    baseveo.jwt(), baseveo.aal(), baseveo.is_anonymous()
    TO anon, authenticated, service_role;
