# Table bloat and autovacuum falling behind

Dead tuples accumulate faster than autovacuum removes them, so tables and
indexes grow and scans read more pages.

## Symptoms

- `n_dead_tup` high relative to `n_live_tup` in `pg_stat_user_tables`.
- Table size grows while the row count is stable.
- Gradual latency increase over days, not a sudden jump.
- `last_autovacuum` old for heavily updated tables such as `user_state` and
  `user_minute_rollups` (every batch updates rollup rows).

## How to confirm

- `SELECT relname, n_live_tup, n_dead_tup, last_autovacuum FROM pg_stat_user_tables ORDER BY n_dead_tup DESC;`
- Long-running transactions holding back the xmin horizon
  (`backend_xmin` in `pg_stat_activity`) prevent cleanup.
- Rule out a missing index: indexes exist and are used; plans did not change.

## Likely causes

- Autovacuum thresholds too high for a frequently updated table.
- A long transaction or replication slot pinning old row versions.
- Autovacuum throttled by `autovacuum_vacuum_cost_limit`.

## Fixes

- Lower `autovacuum_vacuum_scale_factor` for the hot tables.
- End long transactions; drop unused replication slots.
- Run `VACUUM (VERBOSE)` once; use `pg_repack` for severe bloat.
