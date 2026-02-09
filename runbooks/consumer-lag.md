# Consumer falling behind (slow batch processing)

The consumer reads `playback-events` in batches and commits offsets after
each batch is written to Postgres. If batches take longer than events take
to arrive, lag grows without bound.

## Symptoms

- `kafka_consumergroup_lag` for group `consumer` grows steadily and does not
  return to its usual small sawtooth.
- The batch rate (`consumer_batches_total`) falls while batch size pins at
  `BATCH_SIZE`.
- `GET /stats` still answers quickly, but the most recent minutes are
  missing or under-counted because rollups land late.
- The consumer group is `Stable` with its usual member count; there are no
  rebalances.

## How to confirm

- Lag per partition from the AdminClient or `kafka-consumer-groups.sh
  --describe --group consumer`: all partitions lag, not one.
- Check whether the consumer is slow on purpose: `GET /admin/delay` on the
  consumer, or the gauge `consumer_batch_delay_seconds`. Non-zero means an
  artificial per-batch delay is set.
- Check where batch time goes: `consumer_batch_duration_seconds` (time in
  Postgres) versus the batch rate. Normal write time with a low batch rate
  points at the consumer itself, not the database.
- Rule out the look-alikes: no rollup sequential scans (not a missing
  index), normal connection count (not connection exhaustion), group state
  `Stable` (not a rebalancing storm), `consumer_db_errors_total` flat.

## Likely causes

- An artificial delay set through the consumer admin endpoint.
- A code change that made per-batch work slower (extra queries, smaller
  batches, synchronous calls).
- Too little consumer parallelism for the incoming rate.
- Upstream traffic spike beyond what one consumer instance can absorb.

## Fixes

- Clear an artificial delay: `PUT /admin/delay {"delay_ms": 0}`.
- Raise `BATCH_SIZE` or `FETCH_MIN_BYTES` so each transaction carries more
  records.
- Run more consumer instances (up to the partition count, 6) so partitions
  are processed in parallel.
- Expected impact: lag stops growing at once and drains at the difference
  between the processing rate and the incoming rate.
