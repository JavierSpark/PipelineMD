# Benchmarks

Load tests run against the compose stack. All
numbers come from one machine and are only comparable with each other.

## Setup

- Host: macOS, Docker via Colima (qemu VM, 4 vCPU, 6 GB). The whole stack,
  the three exporters, Prometheus and k6 share those four cores. The VM clock
  source is `hpet`, so reading the clock is a hypervisor trap and shows up in
  CPU profiles far more than it would on a real host.
- k6 1.1.0 in a container on the compose network (`make loadtest-steady`,
  `make loadtest-spike`), talking to `ingest:8080` and `consumer:8081`
  directly. Events are schema-valid, 50 per `POST /events`, spread over 1,000
  users and 100 content ids; no duplicates.
- Steady scenario: 20 batches/s (1,000 events/s) for 60 s, plus 10
  `GET /stats/users/{id}` per second over the last hour.
- Spike scenario: 10 batches/s (500 events/s) for 20 s, ramp over 5 s to
  60 batches/s (3,000 events/s) for 20 s, ramp down over 5 s, 20 s at base;
  reads at 10/s throughout.
- Service metrics from Prometheus over each run's window (30 s rate
  windows). CPU profiles: 30 s of `/debug/pprof/profile` in the middle of
  each steady run.

Before = the stack as it was when load testing started. After = the four
changes listed below.

## POST /events

| Scenario | | p50 | p95 | p99 | max | failed |
|---|---|---|---|---|---|---|
| steady | before | 18.0 ms | 32.5 ms | 69.3 ms | 192 ms | 0 |
| steady | after | 14.9 ms | 24.9 ms | 44.4 ms | 359 ms | 0 |
| spike | before | 53.4 ms | 248 ms | 483 ms | 638 ms | 0 |
| spike | after | 16.1 ms | 41.7 ms | 71.9 ms | 120 ms | 0 |

Throughput was the offered rate in every run (1,000 events/s steady; 3,000
events/s at the top of the spike, 1,775 batches over the 70 s), with no
failed requests. The steady-after `max` is a single outlier; its p99 is the
better number.

Inside the ingest request, from the service histograms:

| | steady before | steady after | spike before | spike after |
|---|---|---|---|---|
| Redis dedup p50 | 4.6 ms | 4.6 ms | 6.3 ms | 4.8 ms |
| Kafka publish p50 | 9.4 ms | 5.7 ms | 30.5 ms | 6.0 ms |
| Kafka publish p99 | 62 ms | 84 ms | 213 ms | 41 ms |
| ingest CPU, peak | 0.28 cores | 0.23 cores | 0.62 cores | 0.47 cores |

## GET /stats/users/{id}

| Scenario | | p50 | p99 | max |
|---|---|---|---|---|
| steady | before | 4.4 ms | 15.4 ms | 27 ms |
| steady | after | 5.1 ms | 20.8 ms | 90 ms |
| spike | before | 6.0 ms | 38.6 ms | 111 ms |
| spike | after | 4.9 ms | 15.8 ms | 20 ms |

The rollup query itself stays under 15 ms at p99 in every run; the read path
was never the bottleneck. Pool wait per acquire stayed at 30 to 50 µs with
`PG_MAX_CONNS=8`, so the pool size was left alone.

## Consumer

| | steady before | steady after | spike before | spike after |
|---|---|---|---|---|
| records per batch, avg | 49 | 296 | 113 | 315 |
| batches (transactions) per second | 16.8 | 3.0 | 11.0 | 4.5 |
| batch write time, avg | 15.7 ms | 29.4 ms | 23.3 ms | 33.5 ms |
| peak insert rate | 1,017/s | 1,021/s | 2,562/s | 2,890/s |
| max consumer group lag | 87 | 768 | 2,525 | 750 |
| consumer CPU, peak | 0.36 cores | 0.18 cores | 0.45 cores | 0.36 cores |

## Changes made

1. **Producer linger 5 ms to 0** (`PRODUCER_LINGER`, ingest). Every POST
   produces synchronously and waits for its own acknowledgement, so linger
   was a fixed wait added to each request; records from concurrent requests
   still coalesce while a produce request is in flight. Publish p50 fell
   from 9.4 to 5.7 ms at steady and from 30.5 to 6.0 ms in the spike, where
   the linger had been compounding with queueing.
2. **One timestamp per produced batch** (`ingest/publish`). franz-go reads
   the clock for every record whose timestamp is zero; with the VM's `hpet`
   clock that was the single largest item in the ingest CPU profile (38 % of
   samples under `time.Now`, 61 % of those from `produce`). Stamping the
   batch once cut that share to 21 % and ingest CPU by about a fifth. On a
   host with a vDSO clock the gain would be small; the change is harmless
   there.
3. **Body buffer sized from Content-Length** (`ingest/server`). `io.ReadAll`
   was 5.5 % of bytes allocated in the handler; pre-sizing removes the
   regrowth copies. Small, kept because it is free.
4. **Consumer fetch minimum 64 KiB, max wait 500 ms** (`FETCH_MIN_BYTES`,
   `FETCH_MAX_WAIT`). With the default of 1 byte the broker answered each
   fetch as soon as one producer batch landed, so the consumer ran one
   transaction (six round trips to Postgres) per ~49 records. Asking the
   broker to fill the fetch raised batches to ~300 records, cut transactions
   per second by five times and consumer CPU by half at steady load, and let
   the consumer peak at 2,890 inserts/s during the spike. The cost is
   visible in the lag column: committed offsets now trail by up to one batch
   (~750 records, at most 500 ms of wait), which is the normal sawtooth for a
   batching consumer rather than a backlog. Freeing the VM's CPU is also most
   of why the ingest spike p99 dropped from 483 to 72 ms; the services share
   four cores.

## Looked at and left alone

- **Schema validation parses every event twice**: `jsonschema` needs a
  decoded `any` tree, then `json.Unmarshal` fills the struct. It is about
  15 % of ingest CPU and 45 % of its allocations, and the same again in the
  consumer. Kept, because the JSON Schema is the contract
  and a hand-written validator would drift from it. A later option is to
  convert the validated tree into the struct without a second parse.
- **Postgres pool size 8**: never contended (30 to 50 µs wait per acquire).
- **Batch write round trips**: each batch is six statements in one
  transaction; pipelining them with `pgx.Batch` would save a few
  milliseconds per batch, which at 3 to 5 batches/s is not worth the code.
- **Redis dedup at 4.6 ms p50** is one pipelined round trip; the time is the
  VM network path, not the client.

## Incident during the baseline

The first spike baseline was discarded. During the preceding steady run
Kafka 4.1.0's group coordinator threw `Histogram recorded value cannot be
negative` (its event-queue timing went negative after a VM clock step).
From then on every coordinator write timed out after 5 s, each `SyncGroup`
failed with `COORDINATOR_NOT_AVAILABLE`, the group rebalanced in a loop and
the consumer never fetched; lag reached 84,300 while the broker spun at two
cores. `docker compose restart kafka` cleared it and the consumer drained the
backlog in 15 s at 3,400 records/s. Ingest alone in that wedged run measured
p50 18 ms / p99 101 ms, better than the valid baseline above because the
consumer was not competing for the VM. The symptom (lag climbing with the
consumer healthy and no DB errors) is worth a runbook entry.

## Reproducing

```sh
make up
make loadtest-steady                                  # defaults above
make loadtest-spike
make loadtest-steady K6_ARGS="-e RATE=40 -e BATCH=100 -e DURATION=2m"
# pprof is on when PPROF=true (set in docker-compose.yml)
go tool pprof -top http://localhost:8080/debug/pprof/profile?seconds=30   # ingest
go tool pprof -top http://localhost:8081/debug/pprof/profile?seconds=30   # consumer
```

Raw k6 output of each run is written to `loadtest/results/` (git-ignored).
