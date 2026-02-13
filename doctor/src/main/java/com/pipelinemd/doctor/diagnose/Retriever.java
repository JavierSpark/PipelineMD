package com.pipelinemd.doctor.diagnose;

import com.pipelinemd.doctor.kb.VectorStore;
import java.util.List;

/** Runbook search used by diagnosis. */
public interface Retriever {
    List<VectorStore.Hit> search(String text, int k) throws Exception;
}
