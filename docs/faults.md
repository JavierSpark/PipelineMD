# Faults

`faults/faults.sh` injects and reverts four faults in the running compose
stack, `faults/faults.sh status` shows what is currently injected, and
`faults/faults.sh check <fault|healthy>` confirms the primary symptom from
Prometheus (it runs `faults/check.py`). Nothing in `faults/` is used by the
services; it talks to the containers with `docker exec` and to the host ports.

```sh
faults/faults.sh seed            # once: ~3M rollup rows, takes a few minutes
make fault-load                  # in another terminal: 15 min of load shaped for the checks
faults/faults.sh check healthy
faults/faults.sh inject missing_index
# wait ~2 minutes for the 2-minute windows to fill
faults/faults.sh check missing_index
faults/faults.sh revert missing_index
faults/faults.sh check healthy
```

Seed before injecting anything: `missing_index` only hurts when the rollup
table is big enough that a sequential scan is clearly slower than the index.
The load matters too: `make fault-load` reads a 7-day window (so the rollup
query depends on the `(user_id, minute)` index rather than the primary key's
`minute` prefix) and re-sends 20 % of events (so evicted dedup keys turn into
consumer duplicates). The check thresholds assume roughly that load; they are
environment variables in `faults/check.py`.

## The four faults

### missing_index

| | |
|---|---|
| Injected by | `DROP INDEX user_minute_rollups_user_minute_idx` (the `(user_id, minute)` index; the `(minute, user_id)` primary key stays) |
| Reverted by | `CREATE INDEX CONCURRENTLY`, then `ANALYZE` |
| Root cause | The per-user rollup query has no index that starts with `user_id`, so every `GET /stats/users/{id}` scans the whole table |
| Primary symptom | `GET /stats` p99 rises by an order of magnitude; `pg_stat_user_tables_seq_scan{relname="user_minute_rollups"}` climbs at the read request rate |
| Secondary symptoms | Postgres CPU and buffer reads rise; every read holds a pool connection for the length of the scan, so `consumer_db_pool_acquire_wait_seconds_total` climbs and, past 8 concurrent reads, requests queue; the consumer's own batch writes share that pool and slow down, so consumer lag can rise |
| Distinguishing evidence | `pg_stat_statements` shows the rollup `SELECT` with a mean time in the hundreds of milliseconds and `pg_stat_user_tables_seq_scan` moving; `pg_indexes` lacks the index; connection count is normal and the consumer's batch delay is zero |

A consumer restart runs `schema.sql`, whose `CREATE INDEX IF NOT EXISTS`
silently reverts this fault.

### consumer_lag

| | |
|---|---|
| Injected by | `PUT /admin/delay {"delay_ms": 2000}` on the consumer, which sleeps that long before every batch write |
| Reverted by | `PUT /admin/delay {"delay_ms": 0}` |
| Root cause | The consumer processes batches slower than events arrive |
| Primary symptom | `kafka_consumergroup_lag` grows steadily (hundreds of records per second at the test rate) and does not drain |
| Secondary symptoms | `consumer_batches_total` rate falls to about one every two seconds while batch size pins at `BATCH_SIZE`; `GET /stats` keeps answering but the most recent minutes are missing or under-counted, since rollups land late |
| Distinguishing evidence | `consumer_batch_delay_seconds` is non-zero (the only fault that sets it); Postgres is healthy: no sequential scans, normal connection count, `consumer_db_errors_total` flat, batch write time normal |

The delay is in memory only; a consumer restart clears it.

### redis_eviction

| | |
|---|---|
| Injected by | `CONFIG SET maxmemory 1mb` and `maxmemory-policy allkeys-lru` on Redis |
| Reverted by | `CONFIG SET maxmemory 0`, `maxmemory-policy noeviction` |
| Root cause | Redis evicts dedup keys long before their 24 h TTL, so a repeated `event_id` looks fresh to ingest and is published again |
| Primary symptom | `redis_evicted_keys_total` rises; `consumer_duplicates_total` rises in line with the duplicate share of the traffic (ingest's own `ingest_duplicates_dropped_total{where="redis"}` goes quiet) |
| Secondary symptoms | `redis_memory_used_bytes` sits at `redis_memory_max_bytes`; `redis_db_keys` stops growing |
| Distinguishing evidence | Evictions are the only signal that none of the other faults produce; the consumer still inserts at the incoming rate (duplicates are absorbed by the `events` primary key), lag stays flat, Postgres is quiet, and counts in the rollups stay correct |

Note that duplicates reaching the consumer cost a conflict per row, not
wrong numbers: the rollups aggregate only inserted rows. Duplicates also
outlast the revert: keys evicted while the fault was in place stay gone, so
repeats of those events keep reaching the consumer until the traffic stops
re-sending them (with `make fault-load`, a few minutes).

### connection_exhaustion

| | |
|---|---|
| Injected by | A detached container (`pipelinemd-fault-connections`) logs in as the ordinary role `fault_holder` and opens `max_connections - superuser_reserved_connections - reserved_connections - in_use - CONN_MARGIN` connections with `application_name=fault_connection_exhaustion`, runs `BEGIN` on each and holds them idle in transaction. With `CONN_MARGIN=0` every ordinary slot is taken and further ordinary logins fail with `remaining connection slots are reserved`; the doctor role still connects through `reserved_connections` |
| Reverted by | Removing the container and `pg_terminate_backend` on anything left with that application name |
| Root cause | Something other than the pipeline holds most of the connection budget |
| Primary symptom | `sum(pg_stat_activity_count)` sits within a few connections of `pg_settings_max_connections` |
| Secondary symptoms | The consumer pool cannot open connections beyond those it already has: under read load `consumer_db_pool_acquire_wait_seconds_total` climbs and, if the pool had to grow, `consumer_db_errors_total` and `/healthz` failures appear (`FATAL: remaining connection slots are reserved`); `GET /stats` latency rises as requests queue for the few pooled connections; batch writes can stall and lag can grow |
| Distinguishing evidence | `pg_stat_activity_count` broken down by `application_name` points at the holder, and by `state` shows them `idle in transaction`; the index is present and there are no sequential scans; the consumer's batch delay is zero; Redis is quiet |

## Telling them apart

The symptoms overlap: `missing_index` and `connection_exhaustion` both
raise `/stats` latency and pool wait; `consumer_lag`, `connection_exhaustion`
and a bad `missing_index` can all grow consumer lag. The signals that
separate them:

| Signal | missing_index | consumer_lag | redis_eviction | connection_exhaustion |
|---|---|---|---|---|
| `pg_stat_user_tables_seq_scan` on rollups | **rising** | flat | flat | flat |
| `pg_indexes` has `user_minute_rollups_user_minute_idx` | **no** | yes | yes | yes |
| `consumer_batch_delay_seconds` | 0 | **> 0** | 0 | 0 |
| `redis_evicted_keys_total` | flat | flat | **rising** | flat |
| `consumer_duplicates_total` | flat | flat | **rising** | flat |
| connections used / `max_connections` | normal | normal | normal | **near 1** |
| `pg_stat_activity_count` by `application_name` | consumer, exporter | same | same | **fault_connection_exhaustion dominates** |
| `kafka_consumergroup_lag` | may rise | **rises steadily** | flat | may rise |

Read the table top to bottom: the first row that lights up names the fault.
Lag on its own never does.

## What the check script asserts

`faults/check.py <target>` evaluates the primary symptom over 2-minute
windows and prints the distinguishing signals as `info` lines:

| Target | Asserted (defaults, override via env) |
|---|---|
| `healthy` | `/stats` p99 < 150 ms (`HEALTHY_STATS_P99`), rollup seq scans < 0.5/s, one-minute lag floor < 1000 (`HEALTHY_LAG`), no evictions, connections < 50 % of max, no consumer DB errors |
| `missing_index` | `/stats` p99 ≥ 500 ms (`FAULT_STATS_P99`); rollup seq scans shown but not asserted, since the planner sometimes walks the `(minute, user_id)` primary key instead of scanning (seen in 2 of 3 eval rounds on 2026-11-18) |
| `consumer_lag` | one-minute lag floor ≥ 1000 (`FAULT_LAG`) and the floor rose ≥ 300 over the last minute (`FAULT_LAG_GROWTH`); the floor ignores the normal per-batch sawtooth |
| `redis_eviction` | evictions > 0 and consumer duplicates > 0 in the last 2 minutes |
| `connection_exhaustion` | connections ≥ 80 % of `max_connections` (`FAULT_CONN_RATIO`) |

Wait about two minutes after an inject or revert before checking so the
windows reflect the new state; after reverting `missing_index` the index
rebuild itself takes a minute on the seeded table.

## Measured

Run on the seeded table (3,010,004 rollup rows) under `make fault-load`,
checking about two minutes after each inject and each revert. Every fault
check passed, and the healthy check passed after every revert.

| Fault | Primary signal while injected | Healthy baseline | After revert |
|---|---|---|---|
| `missing_index` | `/stats` p99 10 s (the request timeout; the histogram tops out there), rollup seq scans 8.7/s, pool wait 7.7 s per acquire, consumer lag 85k | p99 25 ms, 0 seq scans | p99 18 ms two minutes after the index rebuild, lag drained |
| `consumer_lag` | lag floor 34,856 and rising 33,860 per minute with a 2 s batch delay | lag floor 75 | lag 161 two minutes after clearing the delay |
| `redis_eviction` | 168,626 evictions and 9,615 consumer duplicates in two minutes (about 930 evictions/s and 90 duplicates/s), ingest still answering 202 | 0 evictions | 0 evictions, duplicates stop |
| `connection_exhaustion` | 94 of 100 connections in use (85 held, all `idle in transaction`) | 4 of 100 | 8 of 100 |

Two things the run taught:

- `missing_index` is the loudest fault here, and it drags the consumer with
  it: with 8 pooled connections and 10 scans per second taking a second or
  more each, every read queues for a connection, the consumer's batch writes
  queue behind them, and lag climbed to 85,000 within two minutes. That is
  the "a missing index can saturate the pool" overlap from the table above,
  measured.
- Too small a Redis limit is a different fault. A first attempt used
  `maxmemory 1mb`: Redis evicted all 1.07 million dedup keys at once, the
  dictionary tables left behind still exceeded the limit, and every `SET NX`
  then failed or timed out. Ingest returned 503 for 3,798 requests and the
  accepted rate fell to zero; the consumer saw no duplicates because it saw
  no events. The script therefore sizes the limit from Redis's own
  `used_memory_overhead` plus an eighth of the dataset, which keeps eviction
  continuous while writes keep succeeding. Set `REDIS_MAXMEMORY` explicitly
  to reproduce the outage version.

The `connection_exhaustion` run did not produce pool waits or errors because
the consumer already held 7 of its 8 connections and never needed another;
with `CONN_MARGIN=0` or a smaller pool it would. The primary signal, the
connection count, is unambiguous either way.

## What `doctor collect` shows

Bundles collected under `make fault-load` on the seeded table, two minutes
after each inject, compared with one taken just before. Every collector
returned `ok` in every bundle.

| Signal in the bundle | healthy | missing_index | consumer_lag | redis_eviction | connection_exhaustion |
|---|---|---|---|---|---|
| `postgres.indexes` has `user_minute_rollups_user_minute_idx` | yes | **no** | yes | yes | yes |
| `prometheus` rollup seq scans per second | 0 | **9.9** | 0 | 0 | 0 |
| `prometheus` `/stats` p99 | 21 ms | **10 s** | 16 ms | 26 ms | 52 ms |
| `prometheus` pool wait per acquire | 0 | **8.4 s** | 0 | 0 | 0 |
| `kafka` consumer group total lag | 230 | 91,217 | **69,646** | 173 | 88 |
| `prometheus` `consumer_batch_delay_seconds` | 0 | 0 | **2** | 0 | 0 |
| `redis.config` maxmemory / policy | 0 / noeviction | same | same | **146 MB / allkeys-lru** | same |
| `prometheus` evictions per second | 0 | 0 | 0 | **971** | 0 |
| `prometheus` consumer duplicates per second | 0 | 0 | 0 | **67** | 37 (left over) |
| `postgres.activity.totals` backends / max | 10 / 100 | 10 / 100 | 9 / 100 | 9 / 100 | **94 / 100** |
| `postgres.activity` idle in transaction, oldest transaction | 0, 0 s | 0, 2 s | 0, 0 s | 0, 0 s | **85, 127 s** |
| `postgres.activity.by_application_and_state` top client | consumer 8 | consumer 8 | consumer 7 | consumer 7 | **fault_connection_exhaustion 85** |

Bold marks the signal that names the fault; the others are the secondary
effects described above. Two readings worth knowing:

- Under `missing_index` the stats query's plan in `top_queries` switches from
  `user_minute_rollups_user_minute_idx` to `user_minute_rollups_pkey`, not to
  a sequential scan. The doctor plans the `pg_stat_statements` text with
  `EXPLAIN (GENERIC_PLAN)`, which has no parameter values and costs a range
  on the primary key's `minute` prefix as cheaper. The executed queries,
  which do know the user id, scan the table: the per-table seq scan counters
  are the reliable signal, and the query plan change (the user index is no longer
  used) is the corroboration.
- Lag is high under both `missing_index` and `consumer_lag`. Only the batch
  delay and the seq scan rate tell them apart, which is the point of
  collecting both.

With `CONN_MARGIN=0` (every ordinary slot held, 92 of 100 backends plus the
reserved five), `docker compose run --rm doctor collect` still returns all
four collectors `ok`, while an ordinary login fails with `FATAL: remaining
connection slots are reserved for roles with privileges of the
"pg_use_reserved_connections" role`.

The pipeline's own role, `pipeline`, is the Postgres image's superuser and
can use every slot, the doctor's reserved ones included. The fault holder is
therefore an ordinary role, as a real misbehaving client would be. Moving the
services to a non-superuser role would close that gap for real outages.
