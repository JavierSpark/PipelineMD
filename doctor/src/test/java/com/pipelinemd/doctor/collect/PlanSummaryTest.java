package com.pipelinemd.doctor.collect;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class PlanSummaryTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void countsScanKindsAndNamesRelations() throws Exception {
        JsonNode plan = mapper.readTree("""
                [{"Plan": {"Node Type": "Gather Merge", "Total Cost": 60672.5, "Plan Rows": 250, "Plans": [
                   {"Node Type": "Sort", "Total Cost": 59643.6, "Plan Rows": 125, "Plans": [
                     {"Node Type": "Seq Scan", "Relation Name": "user_minute_rollups", "Total Cost": 59639.2,
                      "Plan Rows": 125, "Filter": "((user_id = $1) AND (minute >= $2))"}]},
                   {"Node Type": "Nested Loop", "Plans": [
                     {"Node Type": "Index Scan", "Relation Name": "user_state", "Index Name": "user_state_pkey",
                      "Total Cost": 8.3, "Plan Rows": 1, "Index Cond": "(user_id = $1)"},
                     {"Node Type": "Index Only Scan", "Relation Name": "events", "Index Name": "events_pkey",
                      "Total Cost": 4.1, "Plan Rows": 1}]}]}}]
                """);
        ObjectNode s = PlanSummary.summarize(plan, mapper);
        assertEquals(1, s.get("seq_scans").asInt());
        assertEquals(2, s.get("index_scans").asInt());
        assertEquals(60672.5, s.get("total_cost").asDouble(), 0.001);
        assertEquals(1, s.at("/node_counts/Seq Scan").asInt());
        assertEquals(1, s.at("/node_counts/Sort").asInt());
        assertEquals(3, s.get("scans").size());
        assertEquals("user_minute_rollups", s.at("/scans/0/relation").asText());
        assertEquals("((user_id = $1) AND (minute >= $2))", s.at("/scans/0/filter").asText());
        assertEquals("user_state_pkey", s.at("/scans/1/index").asText());
    }

    @Test
    void plannableStatementsOnly() {
        assertEquals(true, PostgresCollector.plannable("  SELECT 1"));
        assertEquals(true, PostgresCollector.plannable("with x as (select 1) select * from x"));
        assertEquals(false, PostgresCollector.plannable("INSERT INTO events VALUES ($1)"));
        assertEquals(false, PostgresCollector.plannable("BEGIN"));
        assertEquals(false, PostgresCollector.plannable("SET statement_timeout = 1"));
        assertEquals(false, PostgresCollector.plannable("EXPLAIN SELECT 1"));
        assertEquals(false, PostgresCollector.plannable(""));
    }
}
