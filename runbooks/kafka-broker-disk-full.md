# Kafka broker disk full or under-replicated partitions

The broker cannot append to its log, or replicas fall out of sync, so
producers fail or wait.

## Symptoms

- Producer errors such as `NOT_ENOUGH_REPLICAS`, `KAFKA_STORAGE_ERROR` or
  request timeouts; ingest returns 503 on publish failures.
- `kafka_topic_partition_under_replicated_partition` above zero, or the
  in-sync replica count below the replica count.
- The broker's data volume is close to full; log segments are not deleted.
- Consumer lag may fall to zero simply because nothing new is written.

## How to confirm

- `df -h` on the broker data directory.
- Topic description shows ISR smaller than replicas, or offline partitions.
- Ingest logs show `publish failed`; `ingest_errors_total{type="publish"}`
  rises.
- Rule out consumer lag problems: here the producer side fails first.

## Likely causes

- Retention too long for the write rate, or retention by size disabled.
- A follower broker down or slow (in a multi-broker cluster).

## Fixes

- Lower `retention.ms` / set `retention.bytes`, or add disk.
- Restore the failed broker so replicas can catch up.
- Expected impact: produces succeed as soon as the log can append again.
