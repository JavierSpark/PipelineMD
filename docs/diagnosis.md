# Diagnosis

`doctor diagnose` turns one evidence bundle into an improvement plan. It
changes nothing: every fix in it is a suggestion for a person to apply.

```sh
make diagnose                          # collect now, then diagnose (compose)
make diagnose ARGS="--dry-run"         # everything except the model call
doctor diagnose --bundle evidence/evidence-<stamp>.json --baseline evidence/<healthy>.json
```

Output goes to `$DOCTOR_OUT_DIR` (`evidence/` in compose):
`evidence-<stamp>.json` (the bundle, when collected), `diagnosis-<stamp>.json`
(the improvement plan) and `diagnosis-<stamp>.md` (the same, rendered). The markdown is
also printed; `--json` prints the JSON instead. Exit code 3 means the model
gave no usable answer and the result says `fault_class: unknown`.

## Stages

1. **Collect** (`doctor collect`), or read `--bundle`.
2. **Signals.** About twenty checks read values from the bundle and compare
   them with fixed thresholds. With `--baseline`, a numeric signal must also
   be more than twice its value in the baseline bundle. Each signal keeps
   the bundle paths and values it used.
3. **Trim.** No model involved. Anomalous signals go first, most severe
   first (severity grows with the log of value over threshold); the normal
   ones are summarised on one line. The result is cut to
   `EVIDENCE_TOKEN_BUDGET` (default 3000; tokens estimated as characters
   divided by four). An anomaly that does not fit is first shortened to its
   main citation, then dropped and counted in `omitted_anomalies`.
4. **Retrieve.** One query joining the top three anomalies, plus one per
   anomaly; results are merged by runbook, best score first, up to four
   runbooks within `RUNBOOK_TOKEN_BUDGET` (default 1500). If the index or
   embeddings endpoint is unavailable, diagnosis continues without runbooks
   and says so (`--no-retrieval` skips it).
5. **Ask the model** through the OpenAI-compatible
   `POST {LLM_BASE_URL}/chat/completions`, temperature 0, JSON mode unless
   `LLM_JSON_MODE=false`. The system prompt asks for the single root cause,
   tells the model to treat downstream effects as secondary symptoms and not
   as separate faults, lists the allowed `fault_class` values, and requires
   every finding to cite `{ref, value}` pairs copied from the evidence.
6. **Validate** the reply against
   `doctor/src/main/resources/improvement-plan.schema.json`. On failure the
   rejected reply and the validation errors go back to the model once; a
   second failure yields `fault_class: unknown` with the errors recorded. A
   transport error (endpoint down, HTTP error) is not retried.
7. **Ground.** Each cited value must exist in the bundle: at the cited path,
   numbers within 1 % or as a rounding of the real value. Distinctive text
   cited under a wrong path is moved to the path that holds it; numbers are
   never moved, since raw Prometheus samples contain almost any number.
   Citations that fail are removed, findings left with none are dropped and
   listed under `dropped_findings`, and the rest are re-ranked.

## Signals

| Signal | Source in the bundle | Anomalous when |
|---|---|---|
| `rollup_user_index_missing` | `postgres.indexes` | `user_minute_rollups_user_minute_idx` absent |
| `stats_plan_without_user_index` | `postgres.top_queries[].plan_summary` | the stats query's plan does not use that index |
| `stats_p99_seconds` | `prometheus` | above 0.15 s |
| `rollup_seq_scans_per_s` | `prometheus` | above 0.5/s |
| `consumer_lag` | `prometheus` | above 2,000 records |
| `consumer_lag_growth_2m` | `prometheus` raw points | grew by more than 1,000 in two minutes |
| `consumer_batch_delay_seconds` | `prometheus` | above 0 |
| `consumer_group_unstable` | `kafka.consumer_groups` | state is not `Stable` |
| `redis_eviction_policy_set` | `redis.config` | `maxmemory` set with an evicting policy |
| `redis_evictions_per_s` | `prometheus` | above 0.1/s |
| `consumer_duplicates_per_s` | `prometheus` | above 5/s |
| `pg_connections_used_pct` | `postgres.activity.totals` | above 70 % |
| `pg_idle_in_transaction` | `postgres.activity.totals` | more than 5 |
| `pg_oldest_transaction_s` | `postgres.activity.totals` | older than 60 s |
| `pg_unknown_client_connections` | `postgres.activity.by_application_and_state` | a client outside the pipeline holds more than 5 |
| `pool_wait_per_acquire_s` | `prometheus` | above 0.05 s |
| `consumer_db_errors_per_s`, `ingest_5xx_per_s`, `ingest_dedup_errors_per_s` | `prometheus` | above 0 (0.1/s for 5xx) |
| `scrape_targets_down`, `collector_failed` | `prometheus`, bundle | any |

On the recorded fault bundles (test fixtures) the healthy bundle has no
anomalies, and each fault's defining signals fire: the index signals for
`missing_index`, the batch delay and lag for `consumer_lag`, the eviction
policy and evictions for `redis_eviction`, the connection count and the
unknown client for `connection_exhaustion`. Trimmed evidence for the four
faults is 364 to 691 tokens at the default budget, and the tests hold all
four under budgets down to 200 tokens.

## Configuration

| Variable | Default (host run) | Compose default |
|---|---|---|
| `LLM_BASE_URL` | `http://localhost:11434/v1` | `http://ollama:11434/v1` |
| `LLM_MODEL` | `qwen2.5:3b-instruct` | same |
| `LLM_API_KEY` | empty (not sent) | empty |
| `LLM_JSON_MODE` | `true` | `true` |
| `LLM_TIMEOUT_SECONDS` | 600 | 600 |
| `EVIDENCE_TOKEN_BUDGET` | 3000 | 3000 |
| `RUNBOOK_TOKEN_BUDGET` | 1500 | 1500 |

For the local default, pull the model into the Ollama service first:
`docker compose exec ollama ollama pull qwen2.5:3b-instruct`. For a hosted
model, set `LLM_BASE_URL`, `LLM_MODEL` and `LLM_API_KEY`.

## Status

Tested with stubbed models: valid replies, a corrected retry, two invalid
replies, an unreachable endpoint, failed retrieval, and ungrounded findings.
A live dry run against an injected `missing_index` produced the expected
seven anomalies in 691 tokens and retrieved the `missing-index` runbook
first (similarity 0.91).

Live run (2026-11-18, `qwen2.5:3b-instruct` on the compose Ollama service,
CPU only, Colima VM with 8 CPUs and 10 GiB): `missing_index` injected under
fault load, evidence collected with the fault live (558 tokens after
trimming), then diagnosed from that bundle with the load stopped. The model
answered `missing_index` on the first attempt in 218 s, with the missing
index as root cause (the stats query planned on `user_minute_rollups_pkey`)
and the rollup sequential scan rate as a secondary symptom; every citation
was grounded and the suggested fix was to recreate
`user_minute_rollups_user_minute_idx`. The finding titles are loosely worded
("Index Scan Instead of Seek"); the evidence and fix are right. Accuracy over
repeated runs of every fault is in `docs/eval.md` (latest: one round from `make clean`, 4 / 4 faults and one
healthy false positive from a single slow latency sample; after the prompt
changes described there: the prompt now explains the `normal` line, says
that no anomalies means `healthy`, and lists each class's defining signals,
which `PromptTest` keeps in step with `SignalExtractor`). When a reply
fails validation twice, the last one is kept as `meta.rejected_reply`.

A 3B model on CPU needs minutes, not seconds, per diagnosis: about 20 to 25
prompt tokens and 4 to 7 generated tokens per second here, hence the 600 s
default timeout. The 7B model needs about 5 GB and did not fit beside the
stack in the earlier 6 GiB VM.

Known limitation: retrieval returns each runbook's closest section, which is
often the overview rather than the fixes. The model then suggests fixes from
the overview and its own knowledge.
