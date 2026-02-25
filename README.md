# PipelineMD: Event Streaming Doctor

A small video-playback event pipeline in Go (ingest → Kafka → consumer →
Postgres, with Redis dedup and Prometheus), plus **doctor**, a read-only
Java CLI that collects evidence from the running stack, picks out what is
anomalous, retrieves matching runbooks and asks an LLM for a grounded
improvement plan. Four faults can be injected on purpose, and an eval
measures how often the doctor names the right one.

The doctor never changes the system: it reads Postgres, Kafka, Redis and
Prometheus, and every number in its plan is checked against the evidence
before the plan is shown.

## Quickstart

Needs Docker with Compose v2 (the VM should have about 8 CPUs and 10 GB for
the local model), `make` and Python 3. No API key: models run locally in
Ollama.

```sh
git clone https://github.com/JavierSpark/PipelineMD.git && cd PipelineMD
make demo                      # or: make demo FAULT=missing_index
```

The first run builds the images, seeds about 3M rollup rows, pulls
`qwen2.5:3b-instruct` and `nomic-embed-text` (about 2.2 GB) and indexes the
runbooks, which takes 15 to 25 minutes. Then it starts playback traffic,
shows a healthy baseline, injects the fault, prints the fault's metric every
10 seconds until the symptom check confirms it, collects evidence, and runs
`doctor diagnose`. On CPU the model takes a few minutes to answer. Later runs
skip the setup. `make clean` removes everything, models included.

Other entry points:

| Command | What it does |
|---|---|
| `make up` / `make down` / `make clean` | start (and wait for health checks), stop, stop and delete volumes |
| `make collect` | write an evidence bundle to `evidence/` |
| `make diagnose` | collect and diagnose (`ARGS="--dry-run"` stops before the model) |
| `faults/faults.sh inject\|revert\|status\|check <fault>` | drive faults by hand (see `docs/faults.md`) |
| `make eval` | inject every fault under load, diagnose, score, rewrite `docs/eval.md` |
| `make loadtest-steady` / `make loadtest-spike` | k6 benchmarks (`docs/benchmarks.md`) |
| `make test` / `make test-java` / `make test-integration` | Go, Java, and stack-backed tests |

## Architecture

```mermaid
flowchart LR
    k6[k6 / generator] -->|POST /events| ingest
    ingest -->|SET NX dedup| redis[(Redis)]
    ingest -->|produce, key user_id| kafka[(Kafka<br/>playback-events)]
    kafka --> consumer
    consumer -->|raw events + per-minute rollups| pg[(Postgres 17<br/>+ pgvector)]
    client[client] -->|GET /stats/users/id| consumer
    prom[(Prometheus)] -. scrapes .-> ingest & consumer & exporters[pg / redis / kafka exporters]

    subgraph doctor [doctor, read-only]
      collect[collect] --> signals[signals + trimming] --> retrieve[runbook retrieval] --> llm[LLM] --> ground[schema + grounding check]
    end
    collect -. reads .-> pg & kafka & redis & prom
    retrieve -. pgvector .-> pg
```

1. **ingest** (Go) validates events against the JSON Schema, drops repeats
   through Redis `SET NX`, and produces to Kafka with acks=all.
2. **consumer** (Go) writes each poll in one transaction (raw rows plus
   per-user-minute rollups) and commits offsets only afterwards, so replays
   land as counted duplicates; it serves `GET /stats/users/{id}`.
3. **doctor** (Java 21, picocli):
   - `collect` gathers one JSON bundle from the four sources;
   - `diagnose` turns it into signals with fixed thresholds, trims them to a
     token budget, retrieves runbooks from pgvector, asks any
     OpenAI-compatible chat endpoint, validates the reply against a JSON
     schema and drops any finding whose cited numbers are not in the bundle.

Details: `docs/metrics.md`, `docs/faults.md`, `docs/diagnosis.md`.

## Benchmarks

k6 against the compose stack on a 4-vCPU Colima VM, before and after four
tuning changes (producer linger to 0, one timestamp per produced batch,
pre-sized request buffers, consumer fetch minimum). `POST /events` carries
50 events per request; full method and profiles in `docs/benchmarks.md`.

| Scenario | Endpoint | p50 before → after | p99 before → after |
|---|---|---|---|
| steady, 1,000 events/s | `POST /events` | 18.0 → 14.9 ms | 69.3 → 44.4 ms |
| spike to 3,000 events/s | `POST /events` | 53.4 → 16.1 ms | 483 → 71.9 ms |
| steady | `GET /stats/users/{id}` | 4.4 → 5.1 ms | 15.4 → 20.8 ms |
| spike | `GET /stats/users/{id}` | 6.0 → 4.9 ms | 38.6 → 15.8 ms |

## Eval

`make eval` injects each fault under continuous load, waits until the
symptom check confirms it, collects evidence, diagnoses, and compares the
answer with the injected root cause; a healthy case measures false
positives. One round from `make clean`, `qwen2.5:3b-instruct` on CPU,
3,000-token evidence budget:

| Case | Answer | Diagnosis time |
|---|---|---|
| healthy | `missing_index` (false positive) | 218 s |
| missing_index | correct | 274 s |
| consumer_lag | correct | 185 s |
| redis_eviction | correct | 217 s |
| connection_exhaustion | correct | 262 s |

4 / 4 faults. The false positive came from one 199 ms latency sample taken
during collection, in a window that otherwise sat at 27 ms (see
`docs/eval.md`). An earlier 3-round run on a contended VM scored 10 / 12
faults and 0 / 3 false positives, every miss a timeout or schema failure.

Runbook retrieval (`doctor search --eval`, 18 queries, 13 documents
including distractors): hit@1 17/18, hit@3 18/18 with `nomic-embed-text`.
Method, wrong answers and caveats: `docs/eval.md`.

## Choosing a model

The doctor talks to any OpenAI-compatible endpoint; set these in the shell
or an `.env` file next to `docker-compose.yml`:

| Variable | Default | Hosted example |
|---|---|---|
| `LLM_BASE_URL` | `http://ollama:11434/v1` (compose Ollama) | `https://api.openai.com/v1` |
| `LLM_MODEL` | `qwen2.5:3b-instruct` | your provider's model id |
| `LLM_API_KEY` | empty | your key |
| `LLM_JSON_MODE` | `true` | `false` if the server rejects `response_format` |
| `LLM_TIMEOUT_SECONDS` | `600` | `60` is plenty for a hosted model |
| `EMBED_BASE_URL`, `EMBED_MODEL`, `EMBED_DIM`, `EMBED_API_KEY` | Ollama, `nomic-embed-text`, 768 | changing model or dimension rebuilds the runbook index |

`qwen2.5:3b-instruct` is the smallest model that passed the eval and the
default because it fits a laptop VM; 7B did not fit in the VM alongside the
stack. Accuracy varies by model and by prompt: the same 3B model scored
4 / 10 on an earlier prompt. Run `make eval` (or `eval/eval.py --rediagnose`
on saved bundles, which needs no fault injection) before trusting a
different model. Inside compose, `localhost` is the doctor's own container;
use `http://ollama:11434/v1` for the local service.

## Limitations

- **Known faults only.** The signals and thresholds were written for the
  four injected faults, and the eval measures those same four. A fault with
  no signal (disk, network, a poison message) will not be named.
- **Slow on CPU.** The 3B model takes one to ten minutes per diagnosis on
  the laptop VM and can hit the timeout when the host is busy; a hosted
  model answers in seconds.
- **Latency signals read one sample.** A single slow scrape at collection
  time can fire `stats_p99_seconds` on a healthy stack; that is the eval's
  one false positive.
- **Grounding checks numbers, not relevance.** A finding must cite values
  that exist in the bundle, but a small model can cite real numbers for a
  wrong secondary finding (the demo's `consumer_lag` plan adds an unrelated
  "missing index" finding citing lag values).
- **Small evaluation.** A handful of runs per fault at temperature 0; the
  retrieval test queries were written alongside the runbooks.
- **Plans are advice.** The doctor does not apply or verify fixes
  (`--verify` is in the v2 backlog in `PLANdoc.md`).
- **Single-node, local only.** One Kafka broker in KRaft mode, `docker
  compose` only, no auth on any service. Hosted embeddings are supported but
  not yet measured.
- **Postgres plans are generic.** `EXPLAIN (GENERIC_PLAN)` on
  `pg_stat_statements` text can differ from the executed plan.
- **VM clock quirk.** On Colima's `hpet` clock source, Kafka's group
  coordinator occasionally wedges after a clock step and spins CPU; `docker
  compose restart kafka` fixes it, and `make eval` does so automatically.

## License

See `LICENSE`.
