package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;

/** Path-aware reads from an evidence bundle, so every value comes with the path it was read from. */
final class Bundle {
    static final String PROM = "collectors.prometheus.data.queries.";
    static final String PG = "collectors.postgres.data.";
    static final String KAFKA = "collectors.kafka.data.";
    static final String REDIS = "collectors.redis.data.";

    private final JsonNode root;

    Bundle(JsonNode root) {
        this.root = root;
    }

    JsonNode root() {
        return root;
    }

    /** The node at a dotted path with [i] indexes, or a missing node. */
    JsonNode at(String path) {
        JsonNode n = root;
        for (String part : path.split("\\.")) {
            if (n == null || n.isMissingNode()) {
                return MissingNode.getInstance();
            }
            int br = part.indexOf('[');
            String field = br < 0 ? part : part.substring(0, br);
            if (!field.isEmpty()) {
                n = n.path(field);
            }
            while (br >= 0) {
                int end = part.indexOf(']', br);
                n = n.path(Integer.parseInt(part.substring(br + 1, end)));
                br = part.indexOf('[', end);
            }
        }
        return n == null ? MissingNode.getInstance() : n;
    }

    boolean ok(String collector) {
        return "ok".equals(root.path("collectors").path(collector).path("status").asText());
    }

    Ref ref(String path) {
        return new Ref(path, at(path));
    }

    /** Path of the {@code last} value of the first series of a Prometheus query, if present. */
    String promLast(String query) {
        String p = PROM + query + ".series[0].last";
        return at(p).isNumber() ? p : null;
    }
}
