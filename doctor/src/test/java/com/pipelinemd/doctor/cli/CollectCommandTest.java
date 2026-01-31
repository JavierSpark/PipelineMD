package com.pipelinemd.doctor.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipelinemd.doctor.collect.Collector;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

class CollectCommandTest {
    @TempDir
    Path tmp;

    private static Collector fake(String name, boolean ok) {
        return new Collector() {
            public String name() { return name; }
            public JsonNode collect() {
                if (!ok) {
                    throw new IllegalStateException(name + " unavailable");
                }
                return new ObjectMapper().createObjectNode().put("from", name);
            }
        };
    }

    private CollectCommand command(ByteArrayOutputStream out, ByteArrayOutputStream err) {
        CollectCommand c = new CollectCommand();
        c.env = Map.of("DOCTOR_OUT_DIR", tmp.toString());
        c.factory = (cfg, mapper) -> List.of(fake("postgres", true), fake("kafka", false), fake("redis", true));
        c.clock = Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC);
        c.stdout = new PrintStream(out, true);
        c.stderr = new PrintStream(err, true);
        return c;
    }

    @Test
    void writesBundleToDefaultPathAndSucceedsDespiteFailedCollector() throws Exception {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        CollectCommand cmd = command(out, err);
        int code = new CommandLine(cmd).execute();
        assertEquals(0, code);
        Path file = tmp.resolve("evidence-20260102-030405.json");
        assertTrue(Files.exists(file), "expected " + file);
        JsonNode b = new ObjectMapper().readTree(Files.readString(file));
        assertFalse(b.get("ok").asBoolean());
        assertEquals("ok", b.at("/collectors/postgres/status").asText());
        assertEquals("error", b.at("/collectors/kafka/status").asText());
        assertEquals("redis", b.at("/collectors/redis/data/from").asText());
        String log = err.toString();
        assertTrue(log.contains("kafka       error"), log);
        assertTrue(log.contains("some collectors failed"), log);
    }

    @Test
    void onlyAndStdout() throws Exception {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        CollectCommand cmd = command(out, err);
        int code = new CommandLine(cmd).execute("--only", "redis", "--out", "-", "--compact");
        assertEquals(0, code);
        JsonNode b = new ObjectMapper().readTree(out.toString());
        assertEquals(1, b.get("collectors").size());
        assertTrue(b.get("ok").asBoolean());
        assertEquals(1, out.toString().strip().lines().count(), "compact output is one line");
    }

    @Test
    void unknownOnlyIsAnError() {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        int code = new CommandLine(command(out, err)).execute("--only", "nothing");
        assertEquals(2, code);
    }
}
