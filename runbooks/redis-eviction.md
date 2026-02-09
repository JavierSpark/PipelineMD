# Redis evicting dedup keys

Ingest remembers every `event_id` as a Redis key (`dedup:<id>`) with a 24 h
TTL. With a `maxmemory` limit and an eviction policy, Redis removes keys
before their TTL, so repeated events are no longer recognised and are
published again.

## Symptoms

- `redis_evicted_keys_total` rises continuously.
- `consumer_duplicates_total` rises: events that ingest should have dropped
  reach the consumer and are rejected by the `events` primary key.
- `ingest_duplicates_dropped_total{where="redis"}` falls even though
  clients still send repeats.
- `redis_memory_used_bytes` sits at `redis_memory_max_bytes`; the key count
  stops growing.
- Rollup counts stay correct, ingest still answers 202, lag stays flat.

## How to confirm

- `CONFIG GET maxmemory` and `CONFIG GET maxmemory-policy`: a non-zero limit
  with `allkeys-lru`, `allkeys-lfu`, `volatile-*` or `allkeys-random`.
- `INFO stats`: `evicted_keys` increasing between two reads.
- `INFO memory`: `used_memory` close to `maxmemory`.
- Rule out the outage variant: if `used_memory` is above `maxmemory` and
  writes fail with `OOM command not allowed`, see the Redis write outage
  runbook instead.

## Likely causes

- `maxmemory` set too low for the dedup window (key count times about 100
  bytes per key, plus overhead).
- Traffic growth raised the number of live keys past the limit.
- A shared Redis where another workload consumes the memory budget.

## Fixes

- Raise the limit (`CONFIG SET maxmemory <bytes>` and persist it in the
  Redis config) or set it to 0 for no limit.
- Use `noeviction` for a dedup store, so pressure shows up as errors rather
  than silent loss of idempotency.
- Shorten `DEDUP_TTL` if the business accepts a shorter dedup window.
- Expected impact: evictions stop immediately; duplicates at the consumer
  fade as clients stop re-sending events whose keys were already evicted.
