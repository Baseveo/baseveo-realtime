-- Who may receive and send in a private channel (decision 0020). Projects write row level
-- security policies on this table: SELECT lets a caller receive, INSERT (WITH CHECK) lets it
-- send, for the extension 'broadcast' or 'presence' of the topic. For example:
--   CREATE POLICY "members read their rooms" ON realtime.messages FOR SELECT TO authenticated
--       USING (topic = 'room:' || baseveo.user_id());
-- The service checks a caller by inserting rows here and reading them back as the caller, in
-- a transaction it always rolls back: the table stays empty.
CREATE TABLE realtime.messages (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    topic text NOT NULL,
    extension text NOT NULL CHECK (extension IN ('broadcast', 'presence')),
    inserted_at timestamptz NOT NULL DEFAULT now()
);

-- Without a policy, every private channel is closed to anon and authenticated.
ALTER TABLE realtime.messages ENABLE ROW LEVEL SECURITY;

GRANT USAGE ON SCHEMA realtime TO anon, authenticated, service_role;
GRANT SELECT, INSERT ON realtime.messages TO anon, authenticated, service_role;
