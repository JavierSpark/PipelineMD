package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.kb.VectorStore;
import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bundle in, improvement plan out: signals, trimming, retrieval, the model
 * call with one corrective retry, and grounding of every finding. Nothing
 * here changes any system.
 */
public final class Diagnoser {
    static final int MAX_RUNBOOKS = 4;

    private final ObjectMapper mapper;
    private final ChatClient chat;
    private final Retriever retriever;
    private final PlanValidator validator;
    private final Clock clock;

    public Diagnoser(ObjectMapper mapper, ChatClient chat, Retriever retriever, Clock clock) {
        this.mapper = mapper;
        this.chat = chat;
        this.retriever = retriever;
        this.validator = new PlanValidator(mapper);
        this.clock = clock;
    }

    /** Everything up to the model call; also what --dry-run shows. */
    public record Prepared(List<Signal> signals, Trimmer.Trimmed trimmed, List<VectorStore.Hit> runbooks,
                           List<String> retrievalQueries, String retrievalError, List<ChatClient.Message> messages) {}

    public Prepared prepare(JsonNode bundle, JsonNode baseline, int evidenceBudget, int runbookBudget) throws Exception {
        List<Signal> signals = SignalExtractor.extract(bundle, baseline);
        Trimmer.Trimmed trimmed = new Trimmer(mapper).trim(bundle, signals, evidenceBudget);

        List<String> queries = new ArrayList<>();
        List<Signal> top = trimmed.kept().stream().limit(3).toList();
        if (!top.isEmpty()) {
            queries.add(String.join("; ", top.stream().map(Signal::query).toList()));
            top.forEach(s -> queries.add(s.query()));
        }
        Map<String, VectorStore.Hit> best = new LinkedHashMap<>();
        String retrievalError = null;
        if (retriever != null) {
            try {
                for (String q : queries) {
                    for (VectorStore.Hit h : retriever.search(q, 3)) {
                        best.merge(h.source(), h, (a, b) -> a.score() >= b.score() ? a : b);
                    }
                }
            } catch (Exception e) {
                retrievalError = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            }
        }
        List<VectorStore.Hit> ranked = new ArrayList<>(best.values());
        ranked.sort((a, b) -> Double.compare(b.score(), a.score()));
        List<VectorStore.Hit> runbooks = new ArrayList<>();
        int used = 0;
        for (VectorStore.Hit h : ranked) {
            int t = Trimmer.estimateTokens(h.text()) + 20;
            if (runbooks.size() >= MAX_RUNBOOKS || used + t > runbookBudget) {
                continue;
            }
            runbooks.add(h);
            used += t;
        }
        List<ChatClient.Message> messages = Prompt.build(trimmed.evidence(), runbooks, mapper);
        return new Prepared(signals, trimmed, runbooks, queries, retrievalError, messages);
    }

    /** The full diagnosis. Never throws for model failures: the improvement plan says fault_class unknown and why. */
    public ObjectNode diagnose(JsonNode bundle, JsonNode baseline, int evidenceBudget, int runbookBudget) throws Exception {
        long t0 = System.nanoTime();
        Prepared p = prepare(bundle, baseline, evidenceBudget, runbookBudget);
        List<ChatClient.Message> convo = new ArrayList<>(p.messages());
        ObjectNode plan = null;
        List<String> attemptErrors = new ArrayList<>();
        String rejected = null;
        int attempts = 0;
        for (int attempt = 1; attempt <= 2 && plan == null; attempt++) {
            attempts = attempt;
            String reply;
            try {
                reply = chat.complete(convo);
            } catch (Exception e) {
                attemptErrors.add("attempt " + attempt + ": " + (e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage()));
                break; // transport errors are not the model's fault; retrying the same request rarely helps
            }
            PlanValidator.Parsed parsed = validator.parse(reply);
            if (parsed.ok()) {
                plan = parsed.plan();
            } else {
                attemptErrors.add("attempt " + attempt + ": " + String.join("; ", parsed.errors()));
                rejected = reply;
                convo.add(new ChatClient.Message("assistant", reply));
                convo.add(new ChatClient.Message("user", "Your reply was rejected: " + String.join("; ", parsed.errors())
                        + ". Reply again with one corrected JSON object only, in the required shape."));
            }
        }

        ObjectNode out;
        if (plan == null) {
            out = mapper.createObjectNode();
            out.put("fault_class", "unknown");
            out.put("summary", "No valid plan: the model did not return a usable answer.");
            out.putArray("findings");
        } else {
            out = validator.ground(plan, new EvidenceIndex(bundle));
        }
        ObjectNode meta = mapper.createObjectNode();
        meta.put("model", chat.model());
        meta.put("diagnosed_at", clock.instant().toString());
        meta.put("duration_ms", (System.nanoTime() - t0) / 1_000_000);
        meta.put("llm_attempts", attempts);
        if (!attemptErrors.isEmpty()) {
            ArrayNode errs = meta.putArray("llm_errors");
            attemptErrors.forEach(errs::add);
        }
        if (plan == null && rejected != null) {
            // The last reply that failed validation, for whoever debugs the prompt or the model.
            meta.put("rejected_reply", rejected.length() > 4000 ? rejected.substring(0, 4000) + "..." : rejected);
        }
        meta.put("evidence_collected_at", bundle.path("collected_at").asText());
        meta.put("evidence_tokens", p.trimmed().tokens());
        meta.put("anomalies_omitted", p.trimmed().omitted());
        ArrayNode ids = meta.putArray("anomalies");
        p.trimmed().kept().forEach(s -> ids.add(s.id()));
        ArrayNode rb = meta.putArray("runbooks");
        p.runbooks().forEach(h -> rb.add(h.source()));
        if (p.retrievalError() != null) {
            meta.put("retrieval_error", p.retrievalError());
        }
        out.set("meta", meta);
        out.set("evidence", p.trimmed().evidence());
        return out;
    }
}
