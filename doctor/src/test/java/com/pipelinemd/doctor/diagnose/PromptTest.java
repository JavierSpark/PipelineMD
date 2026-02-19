package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class PromptTest {
    private static final List<String> ALL = List.of("healthy-load", "healthy-after", "missing_index", "consumer_lag",
            "redis_eviction", "connection_exhaustion");

    /** The fault_class list in the system prompt. */
    private static String faultList() {
        String s = Prompt.SYSTEM;
        return s.substring(s.indexOf("Choose fault_class"), s.indexOf("Rules:"));
    }

    /** fault_class -> the signal ids after "signals:" before the first ';' (the defining ones). */
    private static Map<String, List<String>> defining() {
        Map<String, List<String>> out = new LinkedHashMap<>();
        Matcher m = Pattern.compile("- (\\w+): .*?\\(signals: ([^)]*)\\)").matcher(faultList());
        while (m.find()) {
            out.put(m.group(1), ids(m.group(2).split(";")[0]));
        }
        return out;
    }

    private static List<String> ids(String text) {
        List<String> ids = new ArrayList<>();
        Matcher m = Pattern.compile("\\b[a-z0-9]+(?:_[a-z0-9]+)+\\b").matcher(text);
        while (m.find()) {
            ids.add(m.group());
        }
        return ids;
    }

    private static String user(String fixture) throws Exception {
        JsonNode bundle = Fixtures.bundle(fixture);
        Trimmer.Trimmed t = new Trimmer(Fixtures.MAPPER).trim(bundle, SignalExtractor.extract(bundle), 3000);
        return Prompt.build(t.evidence(), List.of(), Fixtures.MAPPER).get(1).content();
    }

    @Test
    void everySignalIdInTheFaultListExists() {
        Set<String> known = new HashSet<>();
        for (String f : ALL) {
            SignalExtractor.extract(Fixtures.bundle(f)).forEach(s -> known.add(s.id()));
        }
        Matcher m = Pattern.compile("\\(signals: ([^)]*)\\)").matcher(faultList());
        int checked = 0;
        while (m.find()) {
            for (String id : ids(m.group(1))) {
                assertTrue(known.contains(id), "prompt names unknown signal " + id);
                checked++;
            }
        }
        assertTrue(checked >= 10, "expected the fault list to name signals, found " + checked);
    }

    @Test
    void eachFaultsDefiningSignalsFireOnItsBundle() {
        Map<String, List<String>> defining = defining();
        for (String fault : Fixtures.FAULTS) {
            List<String> ids = defining.get(fault);
            assertTrue(ids != null && !ids.isEmpty(), "no defining signals for " + fault);
            Set<String> anomalous = new HashSet<>();
            SignalExtractor.extract(Fixtures.bundle(fault)).stream().filter(Signal::anomalous).forEach(s -> anomalous.add(s.id()));
            assertTrue(ids.stream().anyMatch(anomalous::contains), fault + ": none of " + ids + " in " + anomalous);
        }
    }

    @Test
    void saysSoWhenThereAreNoAnomalies() throws Exception {
        assertTrue(user("healthy-load").contains("there are no anomalies"));
        for (String fault : Fixtures.FAULTS) {
            assertFalse(user(fault).contains("there are no anomalies"), fault);
        }
    }
}
