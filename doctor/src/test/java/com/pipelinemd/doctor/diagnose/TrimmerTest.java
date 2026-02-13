package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TrimmerTest {
    @ParameterizedTest(name = "{0} under {1} tokens")
    @CsvSource({
            "missing_index, 3000", "consumer_lag, 3000", "redis_eviction, 3000", "connection_exhaustion, 3000",
            "missing_index, 400", "consumer_lag, 400", "redis_eviction, 400", "connection_exhaustion, 400",
            "missing_index, 200", "connection_exhaustion, 200", "healthy-load, 120"})
    void staysUnderBudgetMostSevereFirst(String fixture, int budget) throws Exception {
        JsonNode bundle = Fixtures.bundle(fixture);
        List<Signal> signals = SignalExtractor.extract(bundle);
        Trimmer.Trimmed t = new Trimmer(Fixtures.MAPPER).trim(bundle, signals, budget);

        String text = Fixtures.MAPPER.writeValueAsString(t.evidence());
        assertTrue(Trimmer.estimateTokens(text) <= budget, fixture + ": " + Trimmer.estimateTokens(text) + " > " + budget);
        assertEquals(Trimmer.estimateTokens(text), t.tokens());

        long anomalous = signals.stream().filter(Signal::anomalous).count();
        assertEquals(anomalous, t.kept().size() + t.omitted(), "every anomaly is either kept or counted as omitted");
        JsonNode arr = t.evidence().get("anomalies");
        for (int i = 1; i < arr.size(); i++) {
            assertTrue(arr.get(i - 1).get("severity").asDouble() >= arr.get(i).get("severity").asDouble(), "sorted by severity");
        }
        if (budget >= 3000) {
            assertEquals(0, t.omitted(), "the default budget keeps every anomaly");
        }
    }
}
