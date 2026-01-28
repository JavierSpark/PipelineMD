# Metrics

Prometheus runs at <http://localhost:9090> and scrapes every target every 5 s.
Scrape config: `deploy/prometheus/prometheus.yml`. Data is kept for two days in
the `prometheus-data` volume (`make clean` deletes it).

| Job | Target | Source |
|---|---|---|
| `ingest` | `ingest:8080/metrics` | the ingest service (`ingest/server/metrics.go`) |
| `consumer` | `consumer:8081/metrics` | the consumer service (`consumer/server/metrics.go`) |
| `postgres` | `postgres-exporter:9187` | postgres_exporter with the `stat_statements` and `long_running_transactions` collectors enabled |
| `redis` | `redis-exporter:9121` | redis_exporter |
| `kafka` | `kafka-exporter:9308` | kafka_exporter (topics, partitions, consumer groups) |
| `prometheus` | `localhost:9090` | Prometheus itself |

Check all targets are up: `sum(up)` should equal 6, or open
<http://localhost:9090/targets>.

The exporters are also published on the host (ports 9187, 9121, 9308) so
`curl localhost:9187/metrics` works when you want the raw scrape.

## Ingest (`ingest_*`)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ingest_http_request_duration_seconds` | histogram | `route`, `method`, `code` | Request latency per route |
| `ingest_events_received_total` | counter | | Valid events received (after schema validation) |
| `ingest_events_published_total` | counter | | Events produced to Kafka |
| `ingest_duplicates_dropped_total` | counter | | Events dropped by the batch or Redis dedup |
| `ingest_errors_total` | counter | `type` | Failures by type (`validation`, `dedup`, `publish`, `body_too_large`, ...) |
| `ingest_batch_size` | histogram | | Events per `POST /events` |
| `ingest_dedup_duration_seconds` | histogram | | Time spent in the pipelined Redis `SET NX EX` |
| `ingest_publish_duration_seconds` | histogram | | Time spent in the synchronous Kafka produce |

Useful queries:

```promql
# request rate and p99 latency for POST /events
sum(rate(ingest_http_request_duration_seconds_count{route="/events"}[1m]))
histogram_quantile(0.99, sum by (le) (rate(ingest_http_request_duration_seconds_bucket{route="/events"}[1m])))

# events per second and duplicate share
sum(rate(ingest_events_received_total[1m]))
sum(rate(ingest_duplicates_dropped_total[1m])) / sum(rate(ingest_events_received_total[1m]))

# where the time goes
histogram_quantile(0.99, sum by (le) (rate(ingest_dedup_duration_seconds_bucket[1m])))
histogram_quantile(0.99, sum by (le) (rate(ingest_publish_duration_seconds_bucket[1m])))
```

## Consumer (`consumer_*`)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `consumer_records_total` | counter | | Kafka records consumed |
| `consumer_events_inserted_total` | counter | | Rows newly inserted into `events` |
| `consumer_duplicates_total` | counter | | Records already present in Postgres (missed by ingest dedup, or replayed after a restart) |
| `consumer_invalid_records_total` | counter | | Records that failed schema validation and were skipped |
| `consumer_batches_total` | counter | | Batches written |
| `consumer_batch_size` | histogram | | Records per batch |
| `consumer_batch_duration_seconds` | histogram | | Time to write one batch (one transaction) |
| `consumer_db_errors_total` | counter | | Failed batch writes (each is retried) |
| `consumer_commit_errors_total` | counter | | Failed offset commits after a successful write |
| `consumer_http_request_duration_seconds` | histogram | `route`, `method`, `code` | Request latency per route |
| `consumer_stats_query_duration_seconds` | histogram | | Latency of the rollup query behind `GET /stats/users/{id}` |
| `consumer_stats_rows` | histogram | | Rollup rows returned per stats request |
| `consumer_db_pool_max_conns` | gauge | | Pool size (`PG_MAX_CONNS`) |
| `consumer_db_pool_total_conns` | gauge | | Open connections |
| `consumer_db_pool_acquired_conns` | gauge | | Connections currently in use |
| `consumer_db_pool_idle_conns` | gauge | | Connections idle in the pool |
| `consumer_db_pool_acquires_total` | counter | | Acquire calls |
| `consumer_db_pool_empty_acquires_total` | counter | | Acquires that had to wait for a free connection |
| `consumer_db_pool_acquire_wait_seconds_total` | counter | | Total time spent waiting for a connection |
| `consumer_db_pool_canceled_acquires_total` | counter | | Acquires cancelled while waiting |

Useful queries:

```promql
# p99 of GET /stats/users/{id}, and of the query behind it
histogram_quantile(0.99, sum by (le) (rate(consumer_http_request_duration_seconds_bucket{route="/stats/users/{id}"}[1m])))
histogram_quantile(0.99, sum by (le) (rate(consumer_stats_query_duration_seconds_bucket[1m])))

# write throughput and duplicate rate
sum(rate(consumer_events_inserted_total[1m]))
sum(rate(consumer_duplicates_total[1m]))

# pool pressure: mean wait per acquire, and in-use vs max
rate(consumer_db_pool_acquire_wait_seconds_total[1m]) / rate(consumer_db_pool_acquires_total[1m])
consumer_db_pool_acquired_conns / consumer_db_pool_max_conns
```

## Kafka (`kafka_*`)

| Metric | Labels | Meaning |
|---|---|---|
| `kafka_consumergroup_lag` | `consumergroup`, `topic`, `partition` | Records not yet consumed, per partition |
| `kafka_consumergroup_current_offset` | `consumergroup`, `topic`, `partition` | Committed offset |
| `kafka_consumergroup_members` | `consumergroup` | Members in the group |
| `kafka_topic_partition_current_offset` | `topic`, `partition` | Latest offset (high watermark) |
| `kafka_topic_partition_oldest_offset` | `topic`, `partition` | Oldest retained offset |
| `kafka_topic_partitions` | `topic` | Partition count |
| `kafka_brokers` | | Broker count |

```promql
# total lag for the consumer group, and per partition
sum by (consumergroup) (kafka_consumergroup_lag)
kafka_consumergroup_lag{consumergroup="consumer", topic="playback-events"}

# produce rate seen by the broker
sum(rate(kafka_topic_partition_current_offset{topic="playback-events"}[1m]))
```

Lag is sampled from committed offsets, and the consumer commits once per
batch, so a healthy consumer shows a small sawtooth (one batch worth of lag)
rather than a flat zero.

## Postgres (`pg_*`)

| Metric | Labels | Meaning |
|---|---|---|
| `pg_up` | | Exporter can reach Postgres |
| `pg_settings_max_connections` | | `max_connections` |
| `pg_stat_activity_count` | `datname`, `usename`, `application_name`, `state`, `wait_event_type`, `wait_event`, `backend_type` | Backends by state and client; every pool sets a distinct `application_name` |
| `pg_stat_activity_max_tx_duration` | `datname`, `state`, ... | Longest running transaction, seconds |
| `pg_long_running_transactions` | | Transactions open for more than the exporter threshold |
| `pg_stat_database_numbackends` | `datname` | Backends per database |
| `pg_stat_database_xact_commit`, `pg_stat_database_xact_rollback` | `datname` | Transaction counters |
| `pg_stat_database_blks_hit`, `pg_stat_database_blks_read` | `datname` | Buffer cache hits and disk reads |
| `pg_stat_database_deadlocks` | `datname` | Deadlocks |
| `pg_stat_user_tables_seq_scan`, `pg_stat_user_tables_seq_tup_read` | `datname`, `schemaname`, `relname` | Sequential scans per table (the `missing_index` tell) |
| `pg_stat_user_tables_idx_scan` | same | Index scans per table |
| `pg_stat_user_tables_n_live_tup`, `pg_stat_user_tables_n_dead_tup` | same | Row estimates |
| `pg_stat_user_tables_size_bytes` | same | Table size |
| `pg_locks_count` | `datname`, `mode` | Locks held by mode |
| `pg_stat_statements_calls_total` | `datname`, `user`, `queryid` | Calls per statement |
| `pg_stat_statements_seconds_total` | same | Total execution time per statement |
| `pg_stat_statements_rows_total` | same | Rows per statement |
| `pg_stat_statements_block_read_seconds_total`, `..._block_write_seconds_total` | same | Block I/O time (needs `track_io_timing`, which is on) |

```promql
# connections in use vs the limit, and who holds them
sum(pg_stat_activity_count{datname="pipeline"}) / pg_settings_max_connections
sum by (application_name, state) (pg_stat_activity_count{datname="pipeline"})

# sequential scans on the rollup table (should stay flat while the index exists)
rate(pg_stat_user_tables_seq_scan{relname="user_minute_rollups"}[1m])

# slowest statements by mean time
topk(5, rate(pg_stat_statements_seconds_total[5m]) / rate(pg_stat_statements_calls_total[5m]))
```

The exporter labels statements by `queryid` only. To see the text, query the
view directly:

```sql
SELECT queryid, calls, round(mean_exec_time::numeric, 2) AS mean_ms, left(query, 80)
FROM pg_stat_statements ORDER BY mean_exec_time DESC LIMIT 10;
```

`pg_stat_statements` needs two things: `shared_preload_libraries` on the
postgres command line (set in `docker-compose.yml`) and `CREATE EXTENSION`
(run by `deploy/postgres/init/00-extensions.sql` on a fresh volume). A volume
created before this was added has the library loaded but not the extension; run
`CREATE EXTENSION IF NOT EXISTS pg_stat_statements;` once, or `make clean &&
make up`.

## Redis (`redis_*`)

| Metric | Labels | Meaning |
|---|---|---|
| `redis_up` | | Exporter can reach Redis |
| `redis_memory_used_bytes` | | Memory in use |
| `redis_memory_max_bytes` | | `maxmemory` (0 = unlimited) |
| `redis_evicted_keys_total` | | Keys evicted under memory pressure (the `redis_eviction` tell) |
| `redis_expired_keys_total` | | Keys that reached their TTL (normal for dedup keys) |
| `redis_db_keys`, `redis_db_keys_expiring` | `db` | Key counts per database |
| `redis_keyspace_hits_total`, `redis_keyspace_misses_total` | | Lookup hit and miss counters |
| `redis_connected_clients` | | Client connections |
| `redis_mem_fragmentation_ratio` | | RSS over used memory |

```promql
# memory headroom (only meaningful when maxmemory is set)
redis_memory_used_bytes / redis_memory_max_bytes

# evictions per second, and dedup key count
rate(redis_evicted_keys_total[1m])
redis_db_keys{db="db0"}
```

Evictions throw away dedup keys, so a rising `redis_evicted_keys_total`
should be read together with `consumer_duplicates_total`: duplicates that
ingest no longer catches show up there.
