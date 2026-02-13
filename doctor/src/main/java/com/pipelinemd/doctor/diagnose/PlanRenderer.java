package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;

/** Markdown form of an improvement plan. */
public final class PlanRenderer {
    private PlanRenderer() {}

    public static String markdown(JsonNode plan) {
        StringBuilder md = new StringBuilder();
        JsonNode meta = plan.path("meta");
        md.append("# Diagnosis: ").append(plan.path("fault_class").asText()).append("\n\n");
        md.append(plan.path("summary").asText()).append("\n\n");
        if (plan.hasNonNull("root_cause") && !plan.get("root_cause").asText().isBlank()) {
            md.append("**Root cause.** ").append(plan.get("root_cause").asText()).append("\n\n");
        }
        JsonNode findings = plan.path("findings");
        if (findings.isEmpty()) {
            md.append("No findings.\n\n");
        }
        for (JsonNode f : findings) {
            md.append("## ").append(f.path("rank").asInt()).append(". ").append(f.path("title").asText())
                    .append("\n\n");
            md.append("Role: ").append(f.path("role").asText().replace('_', ' '))
                    .append(". Confidence: ").append(String.format("%.0f%%", f.path("confidence").asDouble() * 100)).append(".\n\n");
            md.append("Evidence:\n\n");
            for (JsonNode e : f.path("evidence")) {
                md.append("- `").append(e.path("ref").asText()).append("` = ").append(e.path("value").toString()).append('\n');
            }
            md.append("\nSuggested fix: ").append(f.path("suggested_fix").asText()).append("\n\n");
            md.append("Expected impact: ").append(f.path("expected_impact").asText()).append("\n\n");
        }
        JsonNode dropped = plan.path("dropped_findings");
        if (!dropped.isEmpty()) {
            md.append("## Dropped findings\n\nThese cited values that are not in the evidence bundle:\n\n");
            for (JsonNode d : dropped) {
                md.append("- ").append(d.path("title").asText()).append(": ").append(d.path("reason").asText()).append('\n');
            }
            md.append('\n');
        }
        md.append("---\n\n");
        md.append("Model ").append(meta.path("model").asText()).append(", ")
                .append(meta.path("duration_ms").asLong()).append(" ms, ")
                .append(meta.path("llm_attempts").asInt()).append(" attempt(s). Evidence from ")
                .append(meta.path("evidence_collected_at").asText()).append(", ")
                .append(meta.path("evidence_tokens").asInt()).append(" tokens. Runbooks: ");
        md.append(meta.path("runbooks").isEmpty() ? "none" : String.join(", ", textList(meta.path("runbooks")))).append(".\n");
        if (meta.has("retrieval_error")) {
            md.append("\nRetrieval unavailable: ").append(meta.get("retrieval_error").asText()).append('\n');
        }
        if (meta.has("llm_errors")) {
            md.append("\nModel errors: ").append(String.join(" | ", textList(meta.get("llm_errors")))).append('\n');
        }
        md.append("\nThe doctor is read-only; nothing above has been applied.\n");
        return md.toString();
    }

    private static java.util.List<String> textList(JsonNode arr) {
        java.util.List<String> out = new java.util.ArrayList<>();
        arr.forEach(n -> out.add(n.asText()));
        return out;
    }
}
