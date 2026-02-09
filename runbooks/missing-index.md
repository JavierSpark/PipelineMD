# Missing index on the rollup table

The per-user stats query reads `user_minute_rollups` by `user_id` and a
minute range. It depends on the secondary index
`user_minute_rollups_user_minute_idx (user_id, minute)`. The primary key is
`(minute, user_id)`, which only helps when the minute range is narrow. Without
the secondary index every request scans the table.

## Symptoms

- `GET /stats/users/{id}` latency rises by one or two orders of magnitude;
  p99 can reach the request timeout.
- Sequential scans on `user_minute_rollups` climb at roughly the read
  request rate (`pg_stat_user_tables_seq_scan`), while index scans on that
  table stop growing.
- The rollup `SELECT` in `pg_stat_statements` shows a mean time of hundreds
  of milliseconds or more, with many shared blocks read.
- Secondary: Postgres CPU and disk reads rise; the consumer's connection
  pool waits (`consumer_db_pool_acquire_wait_seconds_total`) because reads
  hold connections for the whole scan; batch writes queue behind them and
  consumer lag can grow.

## How to confirm

- Check the index exists:
  `SELECT indexname FROM pg_indexes WHERE tablename = 'user_minute_rollups';`
- Compare `seq_scan` and `idx_scan` for the table in `pg_stat_user_tables`
  over a minute; a missing or unused index shows `seq_scan` moving.
- Run `EXPLAIN (ANALYZE, BUFFERS)` on the stats query with a real user id and
  a seven-day window: a `Seq Scan` or `Parallel Seq Scan` on
  `user_minute_rollups` with a `user_id` filter confirms it.
- Rule out the look-alikes: connection count is normal (not connection
  exhaustion), the consumer batch delay is zero (not an artificial consumer
  slowdown), no lock waits (not lock contention).

## Likely causes

- The index was dropped by a migration, by hand, or by a failed
  `CREATE INDEX CONCURRENTLY` that left it `INVALID`.
- The index exists but is invalid (`pg_index.indisvalid = false`).
- Planner statistics are stale after a bulk load, so the planner prefers a
  scan; less likely when the index exists and the table is large.

## Fixes

- Recreate it without blocking writes:
  `CREATE INDEX CONCURRENTLY IF NOT EXISTS user_minute_rollups_user_minute_idx ON user_minute_rollups (user_id, minute);`
  then `ANALYZE user_minute_rollups;`
- If an invalid index exists, `DROP INDEX CONCURRENTLY` it first.
- Expected impact: stats p99 back to tens of milliseconds within a minute of
  the build finishing; pool wait and consumer lag recover as reads release
  connections.
- Prevent: keep the index in `consumer/store/schema.sql` (it is recreated on
  consumer start) and alert on rollup sequential scans.
