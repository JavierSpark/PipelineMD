package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.kb.VectorStore;
import java.util.List;

/** The conversation sent to the model. */
public final class Prompt {
    private Prompt() {}

    static final String SYSTEM = """
            You are a read-only diagnostician for an event pipeline: an HTTP ingest service \
            deduplicates events in Redis and publishes them to Kafka; a consumer writes them to \
            Postgres (raw events plus per-user, per-minute rollups) and serves GET /stats from the \
            rollups. You receive the anomalous evidence from one collection, a summary of the signals \
            that looked normal, and excerpts from the team's runbooks.

            Find the single root cause. Faults cascade: one cause produces symptoms elsewhere \
            (a slow query can saturate the connection pool and make the consumer fall behind; \
            exhausted connections can stall writes). Treat such downstream effects as secondary \
            symptoms of the root cause, never as separate faults. Prefer the explanation that \
            accounts for every anomaly.

            Choose fault_class from exactly these values:
            - missing_index: the per-user rollup query has lost its (user_id, minute) index and scans the table
            - consumer_lag: the consumer itself processes batches too slowly, with the database healthy
            - redis_eviction: Redis evicts dedup keys under a memory limit, so duplicates get through
            - connection_exhaustion: a client holds most Postgres connections (often idle in transaction)
            - healthy: no anomaly that indicates a fault
            - unknown: anomalies exist but fit none of the above

            Rules:
            - Every finding must cite evidence as {"ref": <path>, "value": <value>} copied exactly \
            from the "evidence" lists you are given. Do not invent paths or values. Findings without \
            valid citations are discarded.
            - Rank findings: the root cause first (role "root_cause"), then secondary symptoms \
            (role "secondary_symptom"), then other observations.
            - Suggest fixes; the doctor never applies anything. Say what to run or change and the \
            expected impact.
            - confidence is a number from 0 to 1.
            - Reply with one JSON object only, no prose, matching this shape:
            {"fault_class": "...", "summary": "one or two sentences", "root_cause": "...",
             "findings": [{"title": "...", "role": "root_cause|secondary_symptom|observation",
               "evidence": [{"ref": "...", "value": ...}], "suggested_fix": "...",
               "expected_impact": "...", "confidence": 0.0}]}
            """;

    static List<ChatClient.Message> build(ObjectNode trimmed, List<VectorStore.Hit> runbooks, ObjectMapper mapper) throws Exception {
        StringBuilder user = new StringBuilder();
        user.append("Evidence (anomalies first, most severe first):\n");
        user.append(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(trimmed)).append("\n\n");
        if (runbooks.isEmpty()) {
            user.append("Runbook excerpts: none available.\n\n");
        } else {
            user.append("Runbook excerpts (retrieved for these symptoms; they may include near misses):\n");
            for (VectorStore.Hit h : runbooks) {
                user.append("--- ").append(h.source()).append(" / ").append(h.section()).append(" (similarity ")
                        .append(String.format("%.2f", h.score())).append(")\n").append(h.text().strip()).append("\n");
            }
            user.append('\n');
        }
        user.append("Diagnose the root cause and reply with the JSON object.");
        return List.of(new ChatClient.Message("system", SYSTEM), new ChatClient.Message("user", user.toString()));
    }
}
