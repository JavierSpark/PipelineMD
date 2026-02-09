# Postgres lock contention

Sessions wait on locks held by other sessions, so throughput drops even
though the server has spare CPU and I/O.

## Symptoms

- Rising latency on writes to one table; reads may be unaffected.
- Many sessions with `wait_event_type = 'Lock'` in `pg_stat_activity`.
- `pg_locks` shows ungranted locks; `deadlocks` in `pg_stat_database` may rise.
- A long-running transaction or DDL statement at the head of the queue.

## How to confirm

- Find blockers:
  `SELECT pid, pg_blocking_pids(pid), state, left(query, 80) FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0;`
- Check for DDL (`ALTER TABLE`, `CREATE INDEX` without `CONCURRENTLY`)
  holding an `AccessExclusiveLock`.
- Rule out connection exhaustion: total connections are normal, the waiting
  sessions are active, not idle in transaction.

## Likely causes

- Schema changes taking strong locks during traffic.
- Concurrent upserts on the same hot rows (for example the same user and
  minute in the rollup table) from several writers.
- A transaction left open after a `SELECT ... FOR UPDATE`.

## Fixes

- Cancel or terminate the blocker (`pg_cancel_backend`, `pg_terminate_backend`).
- Run DDL with `lock_timeout` set and `CONCURRENTLY` where available.
- Order row updates consistently to avoid deadlocks.
