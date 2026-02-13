package com.pipelinemd.doctor.diagnose;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.api.Test;

class EvidenceIndexTest {
    private static final JsonNodeFactory F = JsonNodeFactory.instance;
    private final EvidenceIndex idx = new EvidenceIndex(Fixtures.bundle("connection_exhaustion"));
    private static final String USED = "collectors.postgres.data.activity.totals.used_pct";

    @Test
    void exactRoundedAndStringFormsMatch() {
        assertEquals(USED, idx.locate(USED, F.numberNode(94.0)));
        assertEquals(USED, idx.locate(USED, F.textNode("94")));
        String oldest = "collectors.postgres.data.activity.totals.oldest_transaction_s";
        double v = idx.get(oldest).asDouble();
        assertEquals(oldest, idx.locate(oldest, F.numberNode(Math.round(v * 10) / 10.0)), "rounded to one decimal");
    }

    @Test
    void wrongPathIsCorrectedForDistinctiveValuesOnly() {
        assertEquals("collectors.postgres.data.activity.by_application_and_state[0].application_name",
                idx.locate("postgres.app", F.textNode("fault_connection_exhaustion")));
        assertNull(idx.locate("made.up.path", F.numberNode(3)), "numbers are never relocated");
        assertNull(idx.locate("made.up.path", F.numberNode(94.0)), "not even ones that exist elsewhere");
        assertNull(idx.locate(USED, F.numberNode(50)), "a different value at the real path does not match");
        assertNull(idx.locate("x", F.textNode("an invented explanation")), "values that are not in the bundle");
    }
}
