package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;

/** One read-only source of evidence. Implementations must not change any system. */
public interface Collector {
    String name();

    JsonNode collect() throws Exception;
}
