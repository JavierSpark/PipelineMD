package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Builds the evidence the model sees: anomalous signals first, most severe
 * first, each with the bundle paths and values it rests on, then a one-line
 * summary of everything that looked normal. The result is cut to fit the
 * token budget; anomalies that do not fit are counted, not silently lost.
 */
public final class Trimmer {
    private final ObjectMapper mapper;

    public Trimmer(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    public record Trimmed(ObjectNode evidence, int tokens, List<Signal> kept, int omitted) {}

    /** A rough token count: about four characters per token for English and JSON. */
    public static int estimateTokens(String s) {
        return (s.length() + 3) / 4;
    }

    public Trimmed trim(JsonNode bundle, List<Signal> signals, int budget) {
        List<Signal> anomalies = new ArrayList<>(signals.stream().filter(Signal::anomalous).toList());
        anomalies.sort(Comparator.comparingDouble(Signal::severity).reversed());

        ObjectNode ev = mapper.createObjectNode();
        ev.put("collected_at", bundle.path("collected_at").asText());
        ObjectNode statuses = ev.putObject("collectors");
        bundle.path("collectors").fields().forEachRemaining(e -> statuses.put(e.getKey(), e.getValue().path("status").asText()));
        ArrayNode arr = ev.putArray("anomalies");

        List<Signal> kept = new ArrayList<>();
        int omitted = 0;
        for (Signal s : anomalies) {
            ObjectNode node = anomaly(s);
            arr.add(node);
            if (tokens(ev) > budget) {
                arr.remove(arr.size() - 1);
                // A smaller form without the supporting refs, before giving up on it.
                ObjectNode slim = anomaly(s);
                ArrayNode refs = (ArrayNode) slim.get("evidence");
                while (refs.size() > 1) {
                    refs.remove(refs.size() - 1);
                }
                arr.add(slim);
                if (tokens(ev) > budget) {
                    arr.remove(arr.size() - 1);
                    omitted++;
                    continue;
                }
            }
            kept.add(s);
        }
        if (omitted > 0) {
            ev.put("omitted_anomalies", omitted);
            // The counter itself costs tokens; give back the least severe kept anomalies until it fits.
            while (tokens(ev) > budget && !kept.isEmpty()) {
                arr.remove(arr.size() - 1);
                kept.remove(kept.size() - 1);
                omitted++;
                ev.put("omitted_anomalies", omitted);
            }
        }

        // Normal signals: as much of the summary as fits, in extraction order.
        List<String> parts = new ArrayList<>();
        for (Signal s : signals) {
            if (s.anomalous()) {
                continue;
            }
            boolean yesNo = s.unit().isEmpty() && s.threshold() == 0;
            parts.add(s.id() + "=" + (yesNo ? "no" : round(s.value()) + s.unit()));
        }
        ev.put("normal", String.join("; ", parts));
        while (tokens(ev) > budget && !parts.isEmpty()) {
            parts.remove(parts.size() - 1);
            ev.put("normal", parts.isEmpty() ? "" : String.join("; ", parts) + "; ...");
        }
        if (tokens(ev) > budget || parts.isEmpty()) {
            ev.remove("normal");
        }
        return new Trimmed(ev, tokens(ev), kept, omitted);
    }

    private ObjectNode anomaly(Signal s) {
        ObjectNode n = mapper.createObjectNode();
        n.put("id", s.id());
        n.put("what", s.title());
        n.put("value", round(s.value()));
        if (!s.unit().isEmpty()) {
            n.put("unit", s.unit());
        }
        n.put("threshold", round(s.threshold()));
        if (s.baseline() != null) {
            n.put("baseline", round(s.baseline()));
        }
        n.put("severity", Math.round(s.severity() * 10) / 10.0);
        ArrayNode refs = n.putArray("evidence");
        for (Ref r : s.refs()) {
            if (r.value() != null && !r.value().isMissingNode() && !r.value().isNull()) {
                refs.addObject().put("ref", r.path()).set("value", r.value());
            }
        }
        return n;
    }

    private int tokens(JsonNode n) {
        try {
            return estimateTokens(mapper.writeValueAsString(n));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    static double round(double v) {
        if (Math.abs(v) >= 100) {
            return Math.round(v);
        }
        return Math.round(v * 10000) / 10000.0;
    }
}
