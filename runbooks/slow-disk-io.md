# Slow disk or I/O saturation on Postgres

Queries get slower across the board because reads and writes wait on
storage, not because of a plan change.

## Symptoms

- Latency rises for every query type at once, writes as well as reads.
- High `blk_read_time` and `blk_write_time` in `pg_stat_statements` and
  `pg_stat_database` (needs `track_io_timing = on`).
- Low cache hit ratio (`blks_hit` versus `blks_read`) or a sudden drop in it.
- Wait events `IO` / `DataFileRead` / `WALWrite` dominate in
  `pg_stat_activity`.
- Checkpoints take long; `checkpoint_write_time` rises.

## How to confirm

- Compare plans before and after: the same index scans, just slower, means
  storage rather than a missing index.
- Check `pg_stat_io` (Postgres 16+) for read and write times per backend type.
- On the host: `iostat -x` shows high `await` and `%util` on the data volume.

## Likely causes

- Noisy neighbour on shared storage, burst credits exhausted on a cloud disk.
- Working set outgrew `shared_buffers` and the OS cache.
- Heavy checkpointing or autovacuum on a large table.

## Fixes

- Move to faster storage or provisioned IOPS.
- Increase memory or `shared_buffers` so the working set fits.
- Spread checkpoints (`checkpoint_completion_target`, `max_wal_size`).
- Expected impact depends on the cause; latency follows disk await.
