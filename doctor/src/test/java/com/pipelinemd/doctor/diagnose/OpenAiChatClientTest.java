package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OpenAiChatClientTest {
    private HttpServer server;
    private final AtomicReference<JsonNode> lastBody = new AtomicReference<>();
    private final AtomicReference<String> lastAuth = new AtomicReference<>();
    private volatile int status = 200;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/chat/completions", ex -> {
            lastBody.set(Fixtures.MAPPER.readTree(ex.getRequestBody()));
            lastAuth.set(ex.getRequestHeaders().getFirst("Authorization"));
            byte[] body = status == 200
                    ? "{\"choices\":[{\"index\":0,\"message\":{\"role\":\"assistant\",\"content\":\"{\\\"ok\\\":true}\"}}]}".getBytes(StandardCharsets.UTF_8)
                    : "{\"error\":{\"message\":\"model not found\"}}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private OpenAiChatClient client(String key, boolean json) {
        return new OpenAiChatClient("http://127.0.0.1:" + server.getAddress().getPort() + "/v1", "m1", key, json,
                Duration.ofSeconds(5), HttpClient.newHttpClient(), Fixtures.MAPPER);
    }

    @Test
    void sendsOpenAiShapedRequest() throws Exception {
        String reply = client("sk-x", true).complete(List.of(new ChatClient.Message("system", "s"), new ChatClient.Message("user", "u")));
        assertEquals("{\"ok\":true}", reply);
        JsonNode b = lastBody.get();
        assertEquals("m1", b.get("model").asText());
        assertEquals(0, b.get("temperature").asInt());
        assertEquals("json_object", b.at("/response_format/type").asText());
        assertEquals("user", b.at("/messages/1/role").asText());
        assertEquals("Bearer sk-x", lastAuth.get());
    }

    @Test
    void jsonModeAndKeyAreOptional() throws Exception {
        client("", false).complete(List.of(new ChatClient.Message("user", "u")));
        assertFalse(lastBody.get().has("response_format"));
        assertEquals(null, lastAuth.get());
    }

    @Test
    void errorsCarryTheServerMessage() {
        status = 404;
        IOException e = assertThrows(IOException.class, () -> client("", true).complete(List.of(new ChatClient.Message("user", "u"))));
        assertTrue(e.getMessage().contains("HTTP 404") && e.getMessage().contains("model not found"), e.getMessage());
    }
}
