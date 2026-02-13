package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.kb.VectorStore;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.junit.jupiter.api.Test;

class DiagnoserTest {
    private final Clock clock = Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC);

    /** Replies from a queue and records every conversation it was sent. */
    static final class StubChat implements ChatClient {
        final Deque<Object> replies = new ArrayDeque<>();
        final List<List<Message>> calls = new ArrayList<>();

        StubChat reply(Object r) {
            replies.add(r);
            return this;
        }

        public String model() { return "stub-model"; }

        public String complete(List<Message> messages) throws Exception {
            calls.add(List.copyOf(messages));
            Object r = replies.poll();
            if (r instanceof Exception e) {
                throw e;
            }
            return (String) r;
        }
    }

    private static String planFor(String fault, String ref, JsonNode value) {
        return """
                {"fault_class": "%s", "summary": "s", "root_cause": "r", "findings": [
                  {"title": "root", "role": "root_cause", "evidence": [{"ref": "%s", "value": %s}],
                   "suggested_fix": "f", "expected_impact": "i", "confidence": 0.8}]}""".formatted(fault, ref, value.toString());
    }

    @Test
    void validReplyBecomesAGroundedPlanWithRunbooksInThePrompt() throws Exception {
        JsonNode bundle = Fixtures.bundle("missing_index");
        String ref = "collectors.prometheus.data.queries.pg_rollups_seq_scan_rate.series[0].last";
        StubChat chat = new StubChat().reply(planFor("missing_index", ref, new EvidenceIndex(bundle).get(ref)));
        List<String> queries = new ArrayList<>();
        Retriever retriever = (text, k) -> {
            queries.add(text);
            return List.of(new VectorStore.Hit("missing-index", "Missing index on the rollup table", "Fixes", 4,
                    "CREATE INDEX CONCURRENTLY ...", 0.71));
        };
        ObjectNode plan = new Diagnoser(Fixtures.MAPPER, chat, retriever, clock).diagnose(bundle, null, 3000, 1500);

        assertEquals("missing_index", plan.get("fault_class").asText());
        assertEquals(1, plan.get("findings").size());
        assertEquals(ref, plan.at("/findings/0/evidence/0/ref").asText());
        assertEquals(1, plan.at("/meta/llm_attempts").asInt());
        assertEquals("stub-model", plan.at("/meta/model").asText());
        assertEquals("missing-index", plan.at("/meta/runbooks/0").asText());
        assertTrue(plan.at("/meta/evidence_tokens").asInt() <= 3000);

        String system = chat.calls.get(0).get(0).content();
        String user = chat.calls.get(0).get(1).content();
        assertTrue(system.contains("secondary symptoms"), "prompt tells the model about downstream effects");
        assertTrue(system.contains("root cause"));
        assertTrue(user.contains("rollup_user_index_missing"), "anomalies are in the prompt");
        assertTrue(user.contains("missing-index / Fixes"), "runbook excerpts are in the prompt");
        assertTrue(queries.get(0).contains(";"), "first query combines the top anomalies");
    }

    @Test
    void invalidReplyIsRetriedOnceWithTheErrors() throws Exception {
        JsonNode bundle = Fixtures.bundle("consumer_lag");
        String ref = "collectors.prometheus.data.queries.consumer_batch_delay_seconds.series[0].last";
        StubChat chat = new StubChat()
                .reply("{\"fault_class\": \"slow_consumer\", \"summary\": \"x\", \"findings\": []}")
                .reply(planFor("consumer_lag", ref, new EvidenceIndex(bundle).get(ref)));
        ObjectNode plan = new Diagnoser(Fixtures.MAPPER, chat, null, clock).diagnose(bundle, null, 3000, 1500);

        assertEquals("consumer_lag", plan.get("fault_class").asText());
        assertEquals(2, plan.at("/meta/llm_attempts").asInt());
        List<ChatClient.Message> second = chat.calls.get(1);
        assertEquals(4, second.size(), "system, user, the rejected reply, the correction request");
        assertEquals("assistant", second.get(2).role());
        assertTrue(second.get(3).content().contains("fault_class"), second.get(3).content());
    }

    @Test
    void twoInvalidRepliesGiveAnUnknownPlanWithTheReasons() throws Exception {
        StubChat chat = new StubChat().reply("I think it is the database.").reply("{\"summary\": 1}");
        ObjectNode plan = new Diagnoser(Fixtures.MAPPER, chat, null, clock).diagnose(Fixtures.bundle("redis_eviction"), null, 3000, 1500);
        assertEquals("unknown", plan.get("fault_class").asText());
        assertEquals(0, plan.get("findings").size());
        assertEquals(2, plan.at("/meta/llm_errors").size());
        assertEquals(2, chat.calls.size(), "exactly one retry");
    }

    @Test
    void endpointFailureIsNotRetriedAndRetrievalFailureIsRecorded() throws Exception {
        StubChat chat = new StubChat().reply(new java.io.IOException("connection refused"));
        Retriever broken = (t, k) -> {
            throw new IllegalStateException("no runbook index yet");
        };
        ObjectNode plan = new Diagnoser(Fixtures.MAPPER, chat, broken, clock).diagnose(Fixtures.bundle("healthy-load"), null, 3000, 1500);
        assertEquals("unknown", plan.get("fault_class").asText());
        assertEquals(1, chat.calls.size());
        assertTrue(plan.at("/meta/llm_errors/0").asText().contains("connection refused"));
    }

    @Test
    void retrievalErrorIsRecordedWhenThereAreAnomalies() throws Exception {
        JsonNode bundle = Fixtures.bundle("redis_eviction");
        String ref = "collectors.redis.data.config.maxmemory-policy";
        StubChat chat = new StubChat().reply(planFor("redis_eviction", ref, new EvidenceIndex(bundle).get(ref)));
        Retriever broken = (t, k) -> {
            throw new IllegalStateException("embeddings endpoint down");
        };
        ObjectNode plan = new Diagnoser(Fixtures.MAPPER, chat, broken, clock).diagnose(bundle, null, 3000, 1500);
        assertEquals("redis_eviction", plan.get("fault_class").asText());
        assertEquals("embeddings endpoint down", plan.at("/meta/retrieval_error").asText());
        assertTrue(chat.calls.get(0).get(1).content().contains("Runbook excerpts: none available"));
    }

    @Test
    void promptEvidenceStaysUnderTheBudgetForAllFaults() throws Exception {
        for (String fault : Fixtures.FAULTS) {
            for (int budget : new int[] {3000, 300}) {
                Diagnoser.Prepared p = new Diagnoser(Fixtures.MAPPER, new StubChat(), null, clock)
                        .prepare(Fixtures.bundle(fault), null, budget, 1500);
                assertTrue(p.trimmed().tokens() <= budget, fault + " " + p.trimmed().tokens() + " > " + budget);
            }
        }
    }
}
