package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Checks the model's reply in two passes: shape (JSON Schema
 * {@code improvement-plan.schema.json}) and grounding (every finding must cite
 * at least one value that exists in the evidence bundle; ungrounded citations
 * are removed and findings left with none are dropped).
 */
public final class PlanValidator {
    private final ObjectMapper mapper;
    private final JsonSchema schema;

    public PlanValidator(ObjectMapper mapper) {
        this.mapper = mapper;
        try (InputStream in = PlanValidator.class.getResourceAsStream("/improvement-plan.schema.json")) {
            this.schema = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(in);
        } catch (java.io.IOException e) {
            throw new IllegalStateException("cannot load improvement-plan.schema.json", e);
        }
    }

    public record Parsed(ObjectNode plan, List<String> errors) {
        public boolean ok() {
            return plan != null && errors.isEmpty();
        }
    }

    /** Parses the reply (tolerating a ```json fence or text around the object) and validates its shape. */
    public Parsed parse(String reply) {
        String text = extractJson(reply);
        if (text == null) {
            return new Parsed(null, List.of("the reply contains no JSON object"));
        }
        JsonNode node;
        try {
            node = mapper.readTree(text);
        } catch (Exception e) {
            return new Parsed(null, List.of("the reply is not valid JSON: " + firstLine(e.getMessage())));
        }
        if (!node.isObject()) {
            return new Parsed(null, List.of("the reply must be a JSON object"));
        }
        Set<ValidationMessage> problems = schema.validate(node);
        List<String> errors = new ArrayList<>();
        for (ValidationMessage m : problems) {
            errors.add(m.getMessage());
        }
        errors.sort(String::compareTo);
        return new Parsed((ObjectNode) node, errors);
    }

    /**
     * Keeps only grounded citations and findings, renumbers ranks, and records
     * what was dropped and why. Returns the cleaned plan (a copy).
     */
    public ObjectNode ground(ObjectNode plan, EvidenceIndex index) {
        ObjectNode out = plan.deepCopy();
        ArrayNode kept = mapper.createArrayNode();
        ArrayNode dropped = mapper.createArrayNode();
        int rank = 1;
        for (JsonNode f : plan.path("findings")) {
            ObjectNode finding = (ObjectNode) f.deepCopy();
            ArrayNode good = mapper.createArrayNode();
            List<String> bad = new ArrayList<>();
            for (JsonNode c : f.path("evidence")) {
                String found = index.locate(c.path("ref").asText(null), c.path("value"));
                if (found == null) {
                    bad.add(c.path("ref").asText() + "=" + c.path("value").asText());
                } else {
                    ObjectNode cite = good.addObject();
                    cite.put("ref", found);
                    cite.set("value", index.get(found));
                }
            }
            if (good.isEmpty()) {
                dropped.addObject().put("title", f.path("title").asText())
                        .put("reason", "no cited value exists in the evidence bundle: " + String.join(", ", bad));
                continue;
            }
            finding.set("evidence", good);
            if (!bad.isEmpty()) {
                var rm = finding.putArray("removed_citations");
                bad.forEach(rm::add);
            }
            finding.put("rank", rank++);
            kept.add(finding);
        }
        out.set("findings", kept);
        if (!dropped.isEmpty()) {
            out.set("dropped_findings", dropped);
        }
        return out;
    }

    static String extractJson(String reply) {
        if (reply == null) {
            return null;
        }
        String s = reply.strip();
        int fence = s.indexOf("```");
        if (fence >= 0) {
            int start = s.indexOf('\n', fence);
            int end = s.indexOf("```", start + 1);
            if (start > 0 && end > start) {
                s = s.substring(start + 1, end).strip();
            }
        }
        int open = s.indexOf('{');
        int close = s.lastIndexOf('}');
        return open >= 0 && close > open ? s.substring(open, close + 1) : null;
    }

    private static String firstLine(String s) {
        return s == null ? "" : s.split("\n")[0];
    }
}
