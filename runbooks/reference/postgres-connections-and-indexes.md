# Reference: PostgreSQL connections, statistics views and indexes

Paraphrased from the PostgreSQL 17 documentation (runtime configuration
"Connections and Authentication", "The Cumulative Statistics System",
"Indexes", and the `pg_stat_statements` module). Source:
https://www.postgresql.org/docs/17/

## Connection limits

`max_connections` is the maximum number of concurrent connections to the
server. `superuser_reserved_connections` slots are kept for superusers.
`reserved_connections` (Postgres 16 and later) keeps a further number of
slots for roles that have the privileges of `pg_use_reserved_connections`;
ordinary roles are refused once only reserved slots remain, with the error
"remaining connection slots are reserved". `idle_in_transaction_session_timeout`
terminates sessions that stay idle inside an open transaction for longer
than the given time.

## pg_stat_activity

One row per server process, showing the database, user, `application_name`,
client address, `state` (`active`, `idle`, `idle in transaction`,
`idle in transaction (aborted)`), `xact_start`, `state_change`, and the wait
event the process is waiting on, if any. `application_name` is set by the
client and is the usual way to tell clients apart.

## pg_stat_user_tables and pg_stat_user_indexes

Per-table counters include `seq_scan` (sequential scans initiated),
`seq_tup_read`, `idx_scan` (index scans initiated), live and dead tuple
estimates, and the last vacuum and analyze times. Per-index counters give
`idx_scan` for each index, which shows whether an index is used at all.

## Indexes and the planner

A B-tree index on `(a, b)` is most efficient for conditions on the leading
column `a`; conditions on `b` alone generally cannot use it efficiently.
`CREATE INDEX CONCURRENTLY` builds an index without locking out writes, at
the cost of a longer build; if it fails it leaves an invalid index that must
be dropped. `EXPLAIN` shows the chosen plan; `EXPLAIN (GENERIC_PLAN)` plans a
parameterised statement without parameter values.

## pg_stat_statements

Tracks planning and execution statistics of all SQL statements: calls,
total and mean execution time, rows, shared blocks hit and read, and I/O
timing when `track_io_timing` is on. It must be loaded through
`shared_preload_libraries` and created with `CREATE EXTENSION`.
