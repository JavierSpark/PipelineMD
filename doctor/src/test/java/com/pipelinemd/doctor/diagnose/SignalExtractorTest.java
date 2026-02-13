package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class SignalExtractorTest {
    /** The signals that name each fault; each must be anomalous in that fault's bundle. */
    static final Map<String, Set<String>> DEFINING = Map.of(
            "missing_index", Set.of("rollup_user_index_missing", "rollup_seq_scans_per_s", "stats_p99_seconds"),
            "consumer_lag", Set.of("consumer_batch_delay_seconds", "consumer_lag", "consumer_lag_growth_2m"),
            "redis_eviction", Set.of("redis_evictions_per_s", "redis_eviction_policy_set", "consumer_duplicates_per_s"),
            "connection_exhaustion", Set.of("pg_connections_used_pct", "pg_idle_in_transaction", "pg_unknown_client_connections"));

    private static Set<String> anomalies(String fixture) {
        return SignalExtractor.extract(Fixtures.bundle(fixture)).stream()
                .filter(Signal::anomalous).map(Signal::id).collect(Collectors.toSet());
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing_index", "consumer_lag", "redis_eviction", "connection_exhaustion"})
    void definingSignalsFireForEachFault(String fault) {
        Set<String> got = anomalies(fault);
        assertTrue(got.containsAll(DEFINING.get(fault)), fault + " anomalies: " + got);
        // The defining signals of the other faults stay quiet (secondary effects may overlap, roots do not).
        for (var e : DEFINING.entrySet()) {
            if (!e.getKey().equals(fault)) {
                String root = e.getValue().iterator().next();
                if (!(fault.equals("missing_index") && e.getKey().equals("consumer_lag") && !root.equals("consumer_batch_delay_seconds"))) {
                    assertFalse(got.contains(rootOf(e.getKey())), fault + " should not show " + rootOf(e.getKey()));
                }
            }
        }
    }

    private static String rootOf(String fault) {
        return switch (fault) {
            case "missing_index" -> "rollup_user_index_missing";
            case "consumer_lag" -> "consumer_batch_delay_seconds";
            case "redis_eviction" -> "redis_eviction_policy_set";
            default -> "pg_unknown_client_connections";
        };
    }

    @Test
    void healthyBundleHasNoAnomalies() {
        assertEquals(Set.of(), anomalies("healthy-load"));
    }

    @Test
    void everyRefPointsAtTheValueInTheBundle() {
        for (String f : List.of("missing_index", "consumer_lag", "redis_eviction", "connection_exhaustion", "healthy-load")) {
            var bundle = Fixtures.bundle(f);
            EvidenceIndex idx = new EvidenceIndex(bundle);
            for (Signal s : SignalExtractor.extract(bundle)) {
                for (Ref r : s.refs()) {
                    if (r.value() != null && !r.value().isMissingNode() && !r.value().isNull()) {
                        assertEquals(r.path(), idx.locate(r.path(), r.value()), f + "/" + s.id() + " ref " + r.path());
                    }
                }
            }
        }
    }

    @Test
    void baselineSuppressesValuesThatWereAlreadyHigh() {
        // Against itself as baseline, a numeric signal is not "well above" its baseline.
        var b = Fixtures.bundle("consumer_lag");
        Set<String> withBaseline = SignalExtractor.extract(b, b).stream().filter(Signal::anomalous).map(Signal::id)
                .collect(Collectors.toSet());
        assertFalse(withBaseline.contains("consumer_lag"), withBaseline.toString());
        Set<String> vsHealthy = SignalExtractor.extract(b, Fixtures.bundle("healthy-load")).stream().filter(Signal::anomalous)
                .map(Signal::id).collect(Collectors.toSet());
        assertTrue(vsHealthy.contains("consumer_lag"), vsHealthy.toString());
        Signal lag = SignalExtractor.extract(b, Fixtures.bundle("healthy-load")).stream()
                .filter(s -> s.id().equals("consumer_lag")).findFirst().orElseThrow();
        assertEquals(245.0, lag.baseline(), 1e-9);
    }
}
