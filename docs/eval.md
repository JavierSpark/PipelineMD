# Evaluation

## Retrieval

`doctor search --eval runbooks/retrieval-test.json` embeds 18 symptom
descriptions, searches the runbook index for each, and reports where the
expected runbook ranks (one result per document, by its closest chunk). It
exits non-zero if any expected runbook falls outside the top three.
`make kb` runs it after indexing.

The corpus is 13 documents and 66 chunks: four runbooks for the injected
faults, six near-miss runbooks (slow disk, rebalancing storm, lock
contention, table bloat, Kafka broker disk full, the Redis write outage),
and three paraphrased reference excerpts from the Postgres, Kafka and Redis
documentation that act as distractors. The test set has three queries per
fault and one per near miss.

| Endpoint | Model | Dimensions | hit@1 | hit@3 | Index time |
|---|---|---|---|---|---|
| Ollama 0.9.6, local (host and compose network) | `nomic-embed-text` | 768 | 17 / 18 | 18 / 18 | 42 s |
| Ollama 0.9.6, local | `all-minilm` | 384 | 18 / 18 | 18 / 18 | 15 s |
| hosted | not yet run | | | | |

The one rank-2 result with `nomic-embed-text` is the query "FATAL remaining
connection slots are reserved, consumer pool cannot get connections", where
the Postgres reference excerpt (which quotes that error) edges out the
connection exhaustion runbook. That is the kind of near miss the reference
documents are there to create.

Caveat: the test queries were written together with the runbooks, so they
share vocabulary with them. The numbers show the pipeline works end to end
and that distractors do not crowd out the right runbook; they overstate how
well retrieval would do on symptom descriptions written by someone else.
The fault-driven evaluation later replaces hand-written queries with
evidence from real injected faults.

Re-indexing with unchanged content embeds nothing (0.3 s). Changing
`EMBED_MODEL` or `EMBED_DIM` makes `doctor search` refuse to run and
`doctor index` rebuild the table, logging the reason.
