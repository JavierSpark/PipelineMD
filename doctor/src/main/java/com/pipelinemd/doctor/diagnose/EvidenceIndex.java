package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * Every scalar in a bundle by its path, so a cited value can be checked: the
 * model may only cite values that are really in the evidence.
 */
public final class EvidenceIndex {
    private final Map<String, JsonNode> leaves = new HashMap<>();

    public EvidenceIndex(JsonNode bundle) {
        walk("", bundle);
    }

    private void walk(String path, JsonNode n) {
        if (n.isObject()) {
            for (Iterator<Map.Entry<String, JsonNode>> it = n.fields(); it.hasNext(); ) {
                var e = it.next();
                walk(path.isEmpty() ? e.getKey() : path + "." + e.getKey(), e.getValue());
            }
        } else if (n.isArray()) {
            for (int i = 0; i < n.size(); i++) {
                walk(path + "[" + i + "]", n.get(i));
            }
        } else if (!n.isNull()) {
            leaves.put(path, n);
        }
    }

    public int size() {
        return leaves.size();
    }

    /** The scalar at path, or null. */
    public JsonNode get(String path) {
        return leaves.get(path);
    }

    /**
     * The path at which a cited value can be found: the cited path itself if
     * it holds that value. A number must be at the cited path, since the
     * bundle holds thousands of raw samples and almost any number appears
     * somewhere. Distinctive text (an application or index name) cited under
     * a wrong path is relocated to the first path holding it. Otherwise null.
     */
    public String locate(String path, JsonNode value) {
        JsonNode at = path == null ? null : leaves.get(path);
        if (at != null && same(at, value)) {
            return path;
        }
        if (!distinctive(value) || value.isNumber() || looksNumeric(value)) {
            return null;
        }
        String best = null;
        for (Map.Entry<String, JsonNode> e : leaves.entrySet()) {
            if (same(e.getValue(), value) && (best == null || e.getKey().compareTo(best) < 0)) {
                best = e.getKey();
            }
        }
        return best;
    }

    static boolean distinctive(JsonNode v) {
        if (v == null || v.isNull() || v.isBoolean()) {
            return false;
        }
        return v.asText().trim().length() >= 4;
    }

    /** Equal as strings, or as numbers within 1 % (models round). */
    static boolean same(JsonNode a, JsonNode b) {
        if (a == null || b == null) {
            return false;
        }
        boolean an = a.isNumber() || looksNumeric(a);
        boolean bn = b.isNumber() || looksNumeric(b);
        if (an && bn) {
            double x = a.isNumber() ? a.asDouble() : Double.parseDouble(a.asText().trim());
            double y = b.isNumber() ? b.asDouble() : Double.parseDouble(b.asText().trim());
            double tol = Math.max(1e-9, Math.abs(x) * 0.01);
            return Math.abs(x - y) <= tol || roundsTo(x, y);
        }
        return a.asText().trim().equalsIgnoreCase(b.asText().trim());
    }

    /** True when y is x rounded to some number of decimals (0.0205 cited as 0.02). */
    private static boolean roundsTo(double x, double y) {
        for (int d = 0; d <= 4; d++) {
            double f = Math.pow(10, d);
            if (Math.round(x * f) / f == y) {
                return true;
            }
        }
        return false;
    }

    private static boolean looksNumeric(JsonNode n) {
        if (!n.isTextual()) {
            return false;
        }
        String s = n.asText().trim();
        return s.matches("-?\\d+(\\.\\d+)?([eE]-?\\d+)?");
    }
}
