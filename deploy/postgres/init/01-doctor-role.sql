-- Read-only role for the doctor. Runs once on a fresh volume; the statements are
-- idempotent so the file can also be applied by hand to an existing database:
--   docker exec -i pipelinemd-postgres psql -U pipeline -d pipeline < deploy/postgres/init/01-doctor-role.sql
--
-- The role can still connect when the pipeline has used up max_connections:
-- postgres keeps reserved_connections slots (set on the command line in
-- docker-compose.yml) for members of pg_use_reserved_connections.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'doctor') THEN
    CREATE ROLE doctor LOGIN PASSWORD 'doctor';
  END IF;
END
$$;

GRANT CONNECT ON DATABASE pipeline TO doctor;
GRANT pg_read_all_stats TO doctor;            -- full pg_stat_activity and pg_stat_statements rows
GRANT pg_use_reserved_connections TO doctor;  -- the reserved slots

-- Application tables: read only, including tables the consumer creates later.
GRANT USAGE ON SCHEMA public TO doctor;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO doctor;
ALTER DEFAULT PRIVILEGES FOR ROLE pipeline IN SCHEMA public GRANT SELECT ON TABLES TO doctor;

-- The doctor's own schema, for the runbook vector table: the one place it writes.
CREATE SCHEMA IF NOT EXISTS doctor AUTHORIZATION doctor;
