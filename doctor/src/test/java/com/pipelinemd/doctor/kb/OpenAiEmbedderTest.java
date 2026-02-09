package com.pipelinemd.doctor.kb;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Exercises the OpenAI wire format against a local stub, the same shape hosted APIs and Ollama return. */
class OpenAiEmbedderTest {
    private HttpServer server;
    private final ObjectMapper mapper = new ObjectMapper();
    private final List<String> authHeaders = new CopyOnWriteArrayList<>();
    private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();
    private final AtomicInteger failuresLeft = new AtomicInteger();
    private volatile int dims = 3;
    private volatile boolean reverse;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/embeddings", ex -> {
            authHeaders.add(String.valueOf(ex.getRequestHeaders().getFirst("Authorization")));
            JsonNode req = mapper.readTree(ex.getRequestBody());
            byte[] body;
            int code = 200;
            if (failuresLeft.getAndDecrement() > 0) {
                code = 503;
                body = "{\"error\":\"loading model\"}".getBytes(StandardCharsets.UTF_8);
            } else {
                JsonNode input = req.get("input");
                batchSizes.add(input.size());
                var data = mapper.createArrayNode();
                List<Integer> order = new ArrayList<>();
                for (int i = 0; i < input.size(); i++) {
                    order.add(i);
                }
                if (reverse) {
                    java.util.Collections.reverse(order);
                }
                for (int i : order) {
                    var item = data.addObject().put("object", "embedding").put("index", i);
                    var emb = item.putArray("embedding");
                    for (int d = 0; d < dims; d++) {
                        emb.add(input.get(i).asText().length() + d * 0.5);
                    }
                }
                var resp = mapper.createObjectNode().put("object", "list").put("model", req.get("model").asText());
                resp.set("data", data);
                body = mapper.writeValueAsBytes(resp);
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

    private OpenAiEmbedder embedder(String key, int dim) {
        return new OpenAiEmbedder("http://127.0.0.1:" + server.getAddress().getPort() + "/v1", "m", key, dim,
                HttpClient.newHttpClient(), mapper, Duration.ofSeconds(5));
    }

    @Test
    void sendsBearerOnlyWithKeyAndKeepsInputOrder() throws Exception {
        reverse = true;
        List<float[]> v = embedder("sk-test", 3).embed(List.of("a", "bbb"));
        assertArrayEquals(new float[] {1f, 1.5f, 2f}, v.get(0));
        assertArrayEquals(new float[] {3f, 3.5f, 4f}, v.get(1));
        assertEquals("Bearer sk-test", authHeaders.get(0));

        embedder("", 3).embed(List.of("x"));
        assertEquals("null", authHeaders.get(1), "no Authorization header without a key (local servers)");
    }

    @Test
    void batchesLargeInputs() throws Exception {
        List<String> in = new ArrayList<>();
        for (int i = 0; i < 70; i++) {
            in.add("t" + i);
        }
        assertEquals(70, embedder("", 3).embed(in).size());
        assertEquals(List.of(32, 32, 6), batchSizes);
    }

    @Test
    void dimensionMismatchFails() {
        dims = 4;
        IOException e = assertThrows(IOException.class, () -> embedder("", 3).embed(List.of("x")));
        assertTrue(e.getMessage().contains("returned 4 dimensions, EMBED_DIM is 3"), e.getMessage());
    }

    @Test
    void retriesOnceOn503ThenGivesUp() throws Exception {
        failuresLeft.set(1);
        assertEquals(1, embedder("", 3).embed(List.of("x")).size());
        failuresLeft.set(2);
        IOException e = assertThrows(IOException.class, () -> embedder("", 3).embed(List.of("x")));
        assertTrue(e.getMessage().contains("HTTP 503"), e.getMessage());
    }

    @Test
    void emptyInputMakesNoRequest() throws Exception {
        assertEquals(0, embedder("", 3).embed(List.of()).size());
        assertNull(authHeaders.isEmpty() ? null : authHeaders.get(0));
    }
}
