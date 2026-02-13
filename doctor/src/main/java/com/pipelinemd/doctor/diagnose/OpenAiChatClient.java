package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;

/**
 * Client for any OpenAI-compatible {@code POST /chat/completions} endpoint,
 * hosted or local (Ollama, llama.cpp, vLLM). Temperature 0. With JSON mode on
 * it asks for {@code response_format: json_object}; turn it off with
 * {@code LLM_JSON_MODE=false} for servers that reject that field.
 */
public final class OpenAiChatClient implements ChatClient {
    private final String baseUrl;
    private final String model;
    private final String apiKey;
    private final boolean jsonMode;
    private final Duration timeout;
    private final HttpClient http;
    private final ObjectMapper mapper;

    public OpenAiChatClient(String baseUrl, String model, String apiKey, boolean jsonMode, Duration timeout,
                            HttpClient http, ObjectMapper mapper) {
        this.baseUrl = baseUrl;
        this.model = model;
        this.apiKey = apiKey == null ? "" : apiKey;
        this.jsonMode = jsonMode;
        this.timeout = timeout;
        this.http = http;
        this.mapper = mapper;
    }

    @Override
    public String model() {
        return model;
    }

    @Override
    public String complete(List<Message> messages) throws IOException, InterruptedException {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", model);
        body.put("temperature", 0);
        body.put("stream", false);
        if (jsonMode) {
            body.putObject("response_format").put("type", "json_object");
        }
        var arr = body.putArray("messages");
        for (Message m : messages) {
            arr.addObject().put("role", m.role()).put("content", m.content());
        }
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseUrl + "/chat/completions"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (!apiKey.isBlank()) {
            req.header("Authorization", "Bearer " + apiKey);
        }
        HttpResponse<String> resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            String msg = resp.body().length() > 300 ? resp.body().substring(0, 300) + "..." : resp.body();
            throw new IOException("chat endpoint " + baseUrl + " answered HTTP " + resp.statusCode() + ": " + msg.strip());
        }
        JsonNode json = mapper.readTree(resp.body());
        JsonNode content = json.path("choices").path(0).path("message").path("content");
        if (!content.isTextual()) {
            throw new IOException("chat response has no choices[0].message.content");
        }
        return content.asText();
    }
}
