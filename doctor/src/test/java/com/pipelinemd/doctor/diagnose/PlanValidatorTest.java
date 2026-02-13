package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class PlanValidatorTest {
    private final PlanValidator v = new PlanValidator(Fixtures.MAPPER);

    static final String GOOD = """
            {"fault_class": "connection_exhaustion", "summary": "A client holds most connections.",
             "root_cause": "fault_connection_exhaustion holds 85 idle-in-transaction connections",
             "findings": [
              {"title": "Unknown client holds connections", "role": "root_cause",
               "evidence": [{"ref": "collectors.postgres.data.activity.totals.used_pct", "value": 94},
                            {"ref": "collectors.postgres.data.activity.totals.idle_in_transaction", "value": 85}],
               "suggested_fix": "terminate the sessions", "expected_impact": "connections drop", "confidence": 0.9},
              {"title": "Invented finding", "role": "observation",
               "evidence": [{"ref": "collectors.postgres.data.activity.totals.used_pct", "value": 12}],
               "suggested_fix": "x", "expected_impact": "y", "confidence": 0.2}]}
            """;

    @Test
    void acceptsFencedJsonAndValidShape() {
        PlanValidator.Parsed p = v.parse("Here you go:\n```json\n" + GOOD + "\n```\nThanks");
        assertTrue(p.ok(), p.errors().toString());
    }

    @Test
    void reportsShapeErrors() {
        PlanValidator.Parsed bad = v.parse("""
                {"fault_class": "disk_full", "summary": "x", "findings": [{"title": "t", "role": "root_cause",
                 "evidence": [], "suggested_fix": "", "expected_impact": "", "confidence": 2}]}""");
        assertFalse(bad.ok());
        String all = String.join(" | ", bad.errors());
        assertTrue(all.contains("fault_class"), all);
        assertTrue(all.contains("evidence"), all);
        assertTrue(all.contains("confidence"), all);
        assertFalse(v.parse("not json at all").ok());
        assertFalse(v.parse("{\"fault_class\": ").ok());
    }

    @Test
    void groundingDropsFindingsWithoutRealValues() {
        ObjectNode plan = v.parse(GOOD).plan();
        ObjectNode grounded = v.ground(plan, new EvidenceIndex(Fixtures.bundle("connection_exhaustion")));
        assertEquals(1, grounded.get("findings").size());
        assertEquals(1, grounded.at("/findings/0/rank").asInt());
        assertEquals(2, grounded.at("/findings/0/evidence").size());
        assertEquals("Invented finding", grounded.at("/dropped_findings/0/title").asText());
        assertTrue(grounded.at("/dropped_findings/0/reason").asText().contains("used_pct=12"));
    }
}
