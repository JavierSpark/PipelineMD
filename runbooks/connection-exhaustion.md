# Postgres connection exhaustion

Postgres allows `max_connections` backends. When another client holds most
of them, the pipeline cannot open the connections it needs.

## Symptoms

- `sum(pg_stat_activity_count)` near `pg_settings_max_connections`.
- Many connections in state `idle in transaction`, often from one
  `application_name` that is not part of the pipeline.
- New logins fail with `FATAL: sorry, too many clients already` or
  `remaining connection slots are reserved`.
- Secondary: consumer pool waits and errors (`consumer_db_errors_total`),
  `/healthz` failures, slower `GET /stats`, consumer lag if batch writes
  cannot get a connection.

## How to confirm

- Group activity:
  `SELECT application_name, state, count(*), max(now() - xact_start) FROM pg_stat_activity GROUP BY 1, 2 ORDER BY 3 DESC;`
- Look for the oldest transactions and their client:
  `SELECT pid, application_name, usename, state, now() - xact_start AS age FROM pg_stat_activity WHERE xact_start IS NOT NULL ORDER BY xact_start LIMIT 10;`
- Rule out the look-alikes: index present and no rollup sequential scans
  (not a missing index), no lock waits (not lock contention).

## Likely causes

- A client that opens transactions and never commits (connection leak,
  stuck job, debugging session left open).
- A pool configured larger than the server allows, or many instances each
  with their own pool.
- A batch job that opens one connection per task.

## Fixes

- Terminate the offending sessions:
  `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '<name>' AND state = 'idle in transaction';`
- Set `idle_in_transaction_session_timeout` so abandoned transactions end on
  their own.
- Put a pooler (PgBouncer) in front, or cap each client's pool.
- Keep `reserved_connections` with a role in `pg_use_reserved_connections`
  for diagnostics, so the doctor can still connect.
- Expected impact: connection count drops at once; pool waits and errors
  stop.
