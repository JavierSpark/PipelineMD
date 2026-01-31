package com.pipelinemd.doctor.collect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipelinemd.doctor.Config;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PrometheusCollectorTest {
    private HttpServer server;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicInteger requests = new AtomicInteger();
    private volatile boolean fail;

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/query_range", ex -> {
            requests.incrementAndGet();
            String q = URLDecoder.decode(ex.getRequestURI().getRawQuery(), StandardCharsets.UTF_8);
            byte[] body;
            int code = 200;
            if (fail) {
                code = 500;
                body = "boom".getBytes(StandardCharsets.UTF_8);
            } else if (q.contains("query=up&")) {
                body = """
                        {"status":"success","data":{"resultType":"matrix","result":[
                          {"metric":{"job":"ingest"},"values":[[1700000000,"1"],[1700000015,"1"]]},
                          {"metric":{"job":"redis"},"values":[[1700000000,"1"],[1700000015,"0"]]}]}}
                        """.getBytes(StandardCharsets.UTF_8);
            } else if (q.contains("histogram_quantile")) {
                body = """
                        {"status":"success","data":{"resultType":"matrix","result":[
                          {"metric":{},"values":[[1700000000,"0.02"],[1700000015,"NaN"],[1700000030,"0.5"]]}]}}
                        """.getBytes(StandardCharsets.UTF_8);
            } else {
                body = "{\"status\":\"success\",\"data\":{\"resultType\":\"matrix\",\"result\":[]}}".getBytes(StandardCharsets.UTF_8);
            }
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(code, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private PrometheusCollector collector() {
        Config cfg = Config.fromEnv(Map.of("PROM_URL", "http://127.0.0.1:" + server.getAddress().getPort()));
        return new PrometheusCollector(cfg, mapper, HttpClient.newHttpClient(),
                Clock.fixed(Instant.parse("2026-01-02T03:04:05Z"), ZoneOffset.UTC));
    }

    @Test
    void runsEveryQueryAndSummarisesSeries() throws Exception {
        JsonNode out = collector().collect();
        assertEquals(PrometheusCollector.QUERIES.size(), requests.get());
        assertEquals(PrometheusCollector.QUERIES.size(), out.get("queries").size());
        assertEquals(0, out.get("queries_failed").asInt());
        assertEquals("2026-01-02T02:49:05Z", out.get("range_start").asText());

        JsonNode up = out.at("/queries/targets_up/series");
        assertEquals(2, up.size());
        assertEquals("redis", up.get(1).at("/labels/job").asText());
        assertEquals(0.0, up.get(1).get("last").asDouble());
        assertEquals(1.0, up.get(1).get("max").asDouble());

        JsonNode p99 = out.at("/queries/ingest_post_p99_seconds/series/0");
        assertEquals(2, p99.get("points").asInt(), "NaN samples are dropped");
        assertEquals(0.5, p99.get("last").asDouble());
        assertEquals(0.02, p99.get("min").asDouble());
        assertEquals(0.26, p99.get("mean").asDouble(), 1e-9);

        assertEquals(0, out.at("/queries/consumer_lag_total/series").size());
    }

    @Test
    void allQueriesFailingIsACollectorError() {
        fail = true;
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> collector().collect());
        assertTrue(e.getMessage().contains("HTTP 500"));
    }
}
