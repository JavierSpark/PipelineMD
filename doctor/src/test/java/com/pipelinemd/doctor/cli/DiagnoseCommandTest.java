package com.pipelinemd.doctor.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

/** End to end through the real OpenAI client against a stub chat server, on a recorded fault bundle. */
class DiagnoseCommandTest {
    @TempDir
    Path tmp;
    private HttpServer server;
    private final AtomicInteger calls = new AtomicInteger();
    private final ObjectMapper mapper = new ObjectMapper();
    private Path bundle;

    @BeforeEach
    void start() throws Exception {
        bundle = tmp.resolve("bundle.json");
        try (var in = getClass().getResourceAsStream("/bundles/connection_exhaustion.json")) {
            Files.write(bundle, in.readAllBytes());
        }
        String plan = """
                {"fault_class": "connection_exhaustion", "summary": "fault_connection_exhaustion holds most connections.",
                 "root_cause": "85 idle-in-transaction connections from an unknown client",
                 "findings": [{"title": "Connections held idle in transaction", "role": "root_cause",
                   "evidence": [{"ref": "collectors.postgres.data.activity.totals.used_pct", "value": 94},
                                {"ref": "collectors.postgres.data.activity.totals.idle_in_transaction", "value": 85}],
                   "suggested_fix": "pg_terminate_backend on application_name fault_connection_exhaustion",
                   "expected_impact": "connections back near 10", "confidence": 0.9}]}""";
        String response = mapper.writeValueAsString(Map.of("choices",
                java.util.List.of(Map.of("message", Map.of("role", "assistant", "content", plan)))));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", ex -> {
            calls.incrementAndGet();
            ex.getRequestBody().readAllBytes();
            byte[] b = response.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, b.length);
            ex.getResponseBody().write(b);
            ex.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private DiagnoseCommand command(ByteArrayOutputStream out) {
        DiagnoseCommand c = new DiagnoseCommand();
        c.env = Map.of("LLM_BASE_URL", "http://127.0.0.1:" + server.getAddress().getPort() + "/v1", "LLM_MODEL", "stub",
                "DOCTOR_OUT_DIR", tmp.toString());
        c.clock = Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC);
        c.out = new PrintStream(out, true);
        c.err = new PrintStream(new ByteArrayOutputStream(), true);
        return c;
    }

    @Test
    void writesJsonAndMarkdownPlans() throws Exception {
        var out = new ByteArrayOutputStream();
        int code = new CommandLine(command(out)).execute("--bundle", bundle.toString(), "--no-retrieval");
        assertEquals(0, code);
        assertEquals(1, calls.get());
        JsonNode plan = mapper.readTree(Files.readString(tmp.resolve("diagnosis-20260102-030405.json")));
        assertEquals("connection_exhaustion", plan.get("fault_class").asText());
        assertEquals(2, plan.at("/findings/0/evidence").size());
        assertEquals("stub", plan.at("/meta/model").asText());
        String md = Files.readString(tmp.resolve("diagnosis-20260102-030405.md"));
        assertTrue(md.startsWith("# Diagnosis: connection_exhaustion"), md);
        assertTrue(md.contains("`collectors.postgres.data.activity.totals.used_pct` = 94"), md);
        assertTrue(md.contains("nothing above has been applied"));
        assertTrue(out.toString().contains("# Diagnosis: connection_exhaustion"));
    }

    @Test
    void dryRunNeverCallsTheModel() throws Exception {
        var out = new ByteArrayOutputStream();
        int code = new CommandLine(command(out)).execute("--bundle", bundle.toString(), "--no-retrieval", "--dry-run");
        assertEquals(0, code);
        assertEquals(0, calls.get());
        assertTrue(out.toString().contains("pg_unknown_client_connections"), out.toString());
        assertTrue(Files.exists(tmp.resolve("prompt-20260102-030405.txt")));
    }
}
