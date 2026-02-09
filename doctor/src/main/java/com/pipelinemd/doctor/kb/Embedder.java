package com.pipelinemd.doctor.kb;

import java.util.List;

/** Turns texts into vectors. One vector per input, in input order. */
public interface Embedder {
    String model();

    int dimension();

    List<float[]> embed(List<String> texts) throws Exception;
}
