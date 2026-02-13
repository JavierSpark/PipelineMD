package com.pipelinemd.doctor.diagnose;

import java.util.List;

/**
 * One check of the evidence against a threshold (or a healthy baseline).
 *
 * @param id        stable identifier, e.g. {@code rollup_seq_scans}
 * @param title     what the signal measures, in words
 * @param value     the observed value (1 or 0 for yes/no checks)
 * @param unit      unit of value and threshold, for display
 * @param threshold the value above which the signal counts as anomalous
 * @param baseline  the same signal in a healthy baseline bundle, or null
 * @param anomalous whether it is out of bounds
 * @param severity  0 when normal; otherwise roughly how far out of bounds (1 to 10)
 * @param refs      bundle paths and values the signal was computed from
 * @param query     a retrieval phrase describing the symptom
 */
public record Signal(String id, String title, double value, String unit, double threshold, Double baseline,
                     boolean anomalous, double severity, List<Ref> refs, String query) {}
