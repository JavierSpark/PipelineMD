# Redis refusing writes (OOM) and ingest outage

`maxmemory` is set below what Redis needs even with every key evicted, so
Redis refuses all write commands. Ingest cannot reserve event ids and
rejects every request.

## Symptoms

- Ingest returns 503 for every `POST /events`;
  `ingest_errors_total{type="dedup"}` climbs at the request rate.
- Ingest logs `redis SET NX pipeline: OOM command not allowed when used memory > 'maxmemory'`.
- `redis_evicted_keys_total` jumps once by the whole key count, then stays
  flat; `redis_db_keys` drops to zero.
- `redis_memory_used_bytes` above `redis_memory_max_bytes`.
- The consumer looks healthy and idle: no lag, no duplicates, because no
  new events reach Kafka.

## How to confirm

- `INFO memory`: `used_memory` greater than `maxmemory` with almost no keys;
  `used_memory_overhead` is most of it.
- `SET probe 1` from `redis-cli` fails with `OOM command not allowed`.
- Distinguish from ordinary eviction: with ordinary eviction writes succeed,
  evictions keep ticking and ingest keeps answering 202.

## Likely causes

- `maxmemory` set far too low, below Redis's own overhead (hash tables
  sized for the earlier key count, client buffers).
- A large unrelated key or client output buffer filling the budget.

## Fixes

- Raise `maxmemory` above `used_memory_overhead` with headroom, or set it
  to 0.
- Use `noeviction` for the dedup store so pressure is visible early.
- Expected impact: ingest recovers on the next request.
