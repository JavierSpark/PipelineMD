package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import java.util.List;

/** Real bundles collected under each injected fault (and healthy runs) on the compose stack. */
final class Fixtures {
    static final ObjectMapper MAPPER = new ObjectMapper();
    static final List<String> FAULTS = List.of("missing_index", "consumer_lag", "redis_eviction", "connection_exhaustion");

    static JsonNode bundle(String name) {
        try (InputStream in = Fixtures.class.getResourceAsStream("/bundles/" + name + ".json")) {
            return MAPPER.readTree(in);
        } catch (Exception e) {
            throw new IllegalStateException("fixture " + name, e);
        }
    }
}
