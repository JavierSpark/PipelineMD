package com.pipelinemd.doctor.collect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;

class BundlerTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private final Clock clock = Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC);

    private Collector named(String name, java.util.concurrent.Callable<JsonNode> body) {
        return new Collector() {
            public String name() { return name; }
            public JsonNode collect() throws Exception { return body.call(); }
        };
    }

    @Test
    void oneFailingOrHangingCollectorDoesNotFailTheBundle() throws Exception {
        List<Collector> cs = List.of(
                named("good", () -> mapper.createObjectNode().put("x", 1)),
                named("broken", () -> { throw new IllegalStateException("db down"); }),
                named("slow", () -> { Thread.sleep(10_000); return mapper.createObjectNode(); }));
        long t0 = System.nanoTime();
        ObjectNode b = new Bundler(mapper, clock).run(cs, Duration.ofMillis(300));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        assertEquals(Bundler.SCHEMA, b.get("schema").asText());
        assertEquals("2026-01-02T03:04:05Z", b.get("collected_at").asText());
        assertFalse(b.get("ok").asBoolean());
        assertEquals("ok", b.at("/collectors/good/status").asText());
        assertEquals(1, b.at("/collectors/good/data/x").asInt());
        assertEquals("error", b.at("/collectors/broken/status").asText());
        assertEquals("IllegalStateException: db down", b.at("/collectors/broken/error").asText());
        assertEquals("timeout", b.at("/collectors/slow/status").asText());
        assertTrue(elapsedMs < 5_000, "hanging collector must be cut off at the timeout, took " + elapsedMs + " ms");
        assertEquals(2, b.get("failed").size());
        // The bundle must serialise as JSON.
        assertTrue(mapper.writeValueAsString(b).contains("\"collectors\""));
    }

    @Test
    void allGoodIsOk() {
        ObjectNode b = new Bundler(mapper, clock).run(List.of(named("a", () -> mapper.createObjectNode())), Duration.ofSeconds(1));
        assertTrue(b.get("ok").asBoolean());
        assertEquals(0, b.get("failed").size());
    }

    @Test
    void describeShowsRootCause() {
        Exception e = new RuntimeException("outer", new java.net.ConnectException("Connection refused"));
        assertEquals("RuntimeException <- ConnectException: Connection refused", Bundler.describe(e));
        assertEquals("IllegalArgumentException: bad", Bundler.describe(new IllegalArgumentException("bad")));
    }
}
