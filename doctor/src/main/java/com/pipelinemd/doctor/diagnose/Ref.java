package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * A pointer into the evidence bundle and the value found there. Paths are
 * dotted field names with [i] for array elements, for example
 * {@code collectors.postgres.data.activity.totals.used_pct}.
 */
public record Ref(String path, JsonNode value) {}
