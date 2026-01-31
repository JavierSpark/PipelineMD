package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Reduces an EXPLAIN (FORMAT JSON) plan to what tells the faults apart: how
 * many scans of each kind it contains, which relations and indexes they touch,
 * and the top-level cost.
 */
public final class PlanSummary {
    private PlanSummary() {}

    public static ObjectNode summarize(JsonNode explainJson, ObjectMapper mapper) {
        JsonNode plan = explainJson.isArray() && !explainJson.isEmpty() ? explainJson.get(0).path("Plan") : explainJson.path("Plan");
        Map<String, Integer> nodeCounts = new LinkedHashMap<>();
        ArrayNode scans = mapper.createArrayNode();
        walk(plan, nodeCounts, scans);
        ObjectNode out = mapper.createObjectNode();
        out.put("total_cost", plan.path("Total Cost").asDouble(0));
        out.put("plan_rows", plan.path("Plan Rows").asLong(0));
        int seq = 0;
        int idx = 0;
        ObjectNode counts = out.putObject("node_counts");
        for (Map.Entry<String, Integer> e : nodeCounts.entrySet()) {
            counts.put(e.getKey(), e.getValue());
            if (e.getKey().equals("Seq Scan")) {
                seq += e.getValue();
            } else if (e.getKey().endsWith("Index Scan") || e.getKey().equals("Index Only Scan") || e.getKey().equals("Bitmap Index Scan")) {
                idx += e.getValue();
            }
        }
        out.put("seq_scans", seq);
        out.put("index_scans", idx);
        out.set("scans", scans);
        return out;
    }

    private static void walk(JsonNode node, Map<String, Integer> counts, ArrayNode scans) {
        if (node == null || node.isMissingNode()) {
            return;
        }
        String type = node.path("Node Type").asText("");
        if (!type.isEmpty()) {
            counts.merge(type, 1, Integer::sum);
            if (type.endsWith("Scan")) {
                ObjectNode s = scans.addObject();
                s.put("node", type);
                if (node.hasNonNull("Relation Name")) {
                    s.put("relation", node.get("Relation Name").asText());
                }
                if (node.hasNonNull("Index Name")) {
                    s.put("index", node.get("Index Name").asText());
                }
                s.put("total_cost", node.path("Total Cost").asDouble(0));
                s.put("plan_rows", node.path("Plan Rows").asLong(0));
                if (node.hasNonNull("Filter")) {
                    s.put("filter", node.get("Filter").asText());
                }
                if (node.hasNonNull("Index Cond")) {
                    s.put("index_cond", node.get("Index Cond").asText());
                }
            }
        }
        for (JsonNode child : node.path("Plans")) {
            walk(child, counts, scans);
        }
    }
}
