package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs collectors concurrently, each under its own timeout, and assembles the
 * evidence bundle. A collector that throws or times out is recorded as such;
 * it never fails the bundle or the other collectors.
 */
public final class Bundler {
    public static final String SCHEMA = "pipelinemd.evidence/1";

    private final ObjectMapper mapper;
    private final Clock clock;

    public Bundler(ObjectMapper mapper, Clock clock) {
        this.mapper = mapper;
        this.clock = clock;
    }

    public ObjectNode run(List<Collector> collectors, Duration timeout) {
        Instant started = clock.instant();
        long t0 = System.nanoTime();
        Map<String, Future<Timed>> futures = new LinkedHashMap<>();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Collector c : collectors) {
                futures.put(c.name(), pool.submit(() -> timed(c)));
            }
            ObjectNode out = mapper.createObjectNode();
            out.put("schema", SCHEMA);
            out.put("collected_at", started.toString());
            ObjectNode results = out.putObject("collectors");
            List<String> failed = new ArrayList<>();
            for (Map.Entry<String, Future<Timed>> e : futures.entrySet()) {
                ObjectNode r = results.putObject(e.getKey());
                try {
                    Timed t = e.getValue().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                    r.put("status", "ok");
                    r.put("duration_ms", t.millis);
                    r.set("data", t.data);
                } catch (TimeoutException te) {
                    e.getValue().cancel(true);
                    r.put("status", "timeout");
                    r.put("duration_ms", timeout.toMillis());
                    r.put("error", "collector did not finish within " + timeout.toSeconds() + "s");
                    failed.add(e.getKey());
                } catch (ExecutionException ee) {
                    Throwable cause = ee.getCause() == null ? ee : ee.getCause();
                    r.put("status", "error");
                    r.put("error", describe(cause));
                    failed.add(e.getKey());
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    r.put("status", "error");
                    r.put("error", "interrupted");
                    failed.add(e.getKey());
                }
            }
            out.put("duration_ms", (System.nanoTime() - t0) / 1_000_000);
            out.put("ok", failed.isEmpty());
            var failedNode = out.putArray("failed");
            failed.forEach(failedNode::add);
            return out;
        }
    }

    private record Timed(JsonNode data, long millis) {}

    private static Timed timed(Collector c) throws Exception {
        long t0 = System.nanoTime();
        JsonNode data = c.collect();
        return new Timed(data, (System.nanoTime() - t0) / 1_000_000);
    }

    /** Root cause class and message, so the bundle says what went wrong without a stack trace. */
    static String describe(Throwable t) {
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        String msg = root.getMessage() == null ? "" : ": " + root.getMessage();
        String head = root == t ? "" : t.getClass().getSimpleName() + " <- ";
        return head + root.getClass().getSimpleName() + msg;
    }
}
