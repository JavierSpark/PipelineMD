package com.pipelinemd.doctor.kb;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Client for any OpenAI-compatible {@code POST /embeddings} endpoint: hosted
 * APIs and local servers such as Ollama or llama.cpp alike. The API key is
 * optional (local servers ignore it). Every returned vector is checked
 * against the configured dimension, so a model mismatch fails loudly instead
 * of being stored.
 */
public final class OpenAiEmbedder implements Embedder {
    static final int BATCH = 32;

    private final String baseUrl;
    private final String model;
    private final String apiKey;
    private final int dimension;
    private final HttpClient http;
    private final ObjectMapper mapper;
    private final Duration timeout;

    public OpenAiEmbedder(String baseUrl, String model, String apiKey, int dimension, HttpClient http, ObjectMapper mapper, Duration timeout) {
        this.baseUrl = baseUrl;
        this.model = model;
        this.apiKey = apiKey == null ? "" : apiKey;
        this.dimension = dimension;
        this.http = http;
        this.mapper = mapper;
        this.timeout = timeout;
    }

    @Override
    public String model() {
        return model;
    }

    @Override
    public int dimension() {
        return dimension;
    }

    @Override
    public List<float[]> embed(List<String> texts) throws IOException, InterruptedException {
        List<float[]> out = new ArrayList<>(texts.size());
        for (int i = 0; i < texts.size(); i += BATCH) {
            out.addAll(embedBatch(texts.subList(i, Math.min(texts.size(), i + BATCH))));
        }
        return out;
    }

    private List<float[]> embedBatch(List<String> batch) throws IOException, InterruptedException {
        ObjectNode body = mapper.createObjectNode();
        body.put("model", model);
        var input = body.putArray("input");
        batch.forEach(input::add);
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(baseUrl + "/embeddings"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body)));
        if (!apiKey.isBlank()) {
            req.header("Authorization", "Bearer " + apiKey);
        }
        HttpResponse<String> resp = send(req.build());
        JsonNode json = mapper.readTree(resp.body());
        JsonNode data = json.path("data");
        if (!data.isArray() || data.size() != batch.size()) {
            throw new IOException("embeddings response has " + data.size() + " items for " + batch.size() + " inputs");
        }
        float[][] vectors = new float[batch.size()][];
        for (JsonNode item : data) {
            int idx = item.has("index") ? item.get("index").asInt() : -1;
            if (idx < 0 || idx >= batch.size() || vectors[idx] != null) {
                throw new IOException("embeddings response has a bad or repeated index: " + idx);
            }
            JsonNode emb = item.path("embedding");
            if (emb.size() != dimension) {
                throw new IOException("model " + model + " returned " + emb.size() + " dimensions, EMBED_DIM is " + dimension);
            }
            float[] v = new float[emb.size()];
            for (int k = 0; k < v.length; k++) {
                v[k] = (float) emb.get(k).asDouble();
            }
            vectors[idx] = v;
        }
        return List.of(vectors);
    }

    /** One retry on 429 and 5xx; other errors surface with the server's message. */
    private HttpResponse<String> send(HttpRequest req) throws IOException, InterruptedException {
        for (int attempt = 1; ; attempt++) {
            HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
            int code = resp.statusCode();
            if (code == 200) {
                return resp;
            }
            boolean retryable = code == 429 || code >= 500;
            if (!retryable || attempt == 2) {
                String msg = resp.body().length() > 300 ? resp.body().substring(0, 300) + "..." : resp.body();
                throw new IOException("embeddings endpoint " + baseUrl + " answered HTTP " + code + ": " + msg.strip());
            }
            Thread.sleep(1000);
        }
    }
}
