-- Projects write their own policies on realtime.messages and add their tables to the
-- publication, and both need the object's owner. The service migrates as its own user
-- (baseveo_platform in baseveo-infra), so hand them to the owner of the database, who runs the
-- project's migrations and Studio. A DDL guard installed by the server refuses every other
-- change from that owner. The new owner of the table needs CREATE on the schema only for the
-- time of the change; the owner of a publication needs CREATE on the database, which the
-- database owner has.
DO $$
DECLARE
    project_owner name := (
        SELECT role.rolname FROM pg_database AS database
        JOIN pg_roles AS role ON role.oid = database.datdba
        WHERE database.datname = current_database());
    project_owner_id oid := (SELECT oid FROM pg_roles WHERE rolname = project_owner);
BEGIN
    IF (SELECT relowner FROM pg_class WHERE oid = 'realtime.messages'::regclass) <> project_owner_id THEN
        EXECUTE format('GRANT CREATE ON SCHEMA realtime TO %I', project_owner);
        EXECUTE format('ALTER TABLE realtime.messages OWNER TO %I', project_owner);
        EXECUTE format('REVOKE CREATE ON SCHEMA realtime FROM %I', project_owner);
    END IF;
    IF (SELECT pubowner FROM pg_publication WHERE pubname = 'baseveo_realtime') <> project_owner_id THEN
        EXECUTE format('ALTER PUBLICATION baseveo_realtime OWNER TO %I', project_owner);
    END IF;
END
$$;
