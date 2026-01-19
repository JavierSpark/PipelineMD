-- Runs once, on a fresh postgres-data volume (docker-entrypoint-initdb.d).
-- pg_stat_statements also needs shared_preload_libraries, set on the postgres
-- command line in docker-compose.yml.
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
