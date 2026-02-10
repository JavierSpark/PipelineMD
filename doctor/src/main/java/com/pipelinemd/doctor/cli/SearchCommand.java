package com.pipelinemd.doctor.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.pipelinemd.doctor.Config;
import com.pipelinemd.doctor.kb.Embedder;
import com.pipelinemd.doctor.kb.KnowledgeBase;
import com.pipelinemd.doctor.kb.VectorStore;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/** {@code doctor search "<text>"}: the runbooks closest to a symptom description. */
@Command(name = "search", mixinStandardHelpOptions = true,
        description = "Find the runbooks closest to a description of symptoms.")
public final class SearchCommand implements Callable<Integer> {
    @Parameters(arity = "0..1", description = "Symptom description")
    String query;

    @Option(names = {"-k", "--top"}, defaultValue = "5", description = "Number of runbooks to return (default: 5)")
    int k;

    @Option(names = "--json", description = "Print results as JSON")
    boolean json;

    @Option(names = "--eval", description = "Run a retrieval test set ([{query, expect}]) and report hit@1 and hit@3; exits 1 if any expected runbook is outside the top 3")
    Path eval;

    Map<String, String> env = System.getenv();
    PrintStream out = System.out;
    PrintStream err = System.err;

    @Override
    public Integer call() throws Exception {
        if ((query == null) == (eval == null)) {
            err.println("search: give either a query or --eval <file>");
            return 2;
        }
        if (k < 1) {
            err.println("search: -k must be at least 1");
            return 2;
        }
        if (query != null && query.isBlank()) {
            err.println("search: the query is empty");
            return 2;
        }
        Config cfg = Config.fromEnv(env);
        ObjectMapper mapper = new ObjectMapper();
        Embedder embedder = KnowledgeBase.embedder(cfg, mapper);
        VectorStore store = new VectorStore();
        try (Connection c = KnowledgeBase.connect(cfg)) {
            if (eval != null) {
                return runEval(c, store, embedder, mapper);
            }
            List<VectorStore.Hit> hits = store.search(c, embedder.embed(List.of(query)).get(0), embedder.model(), k);
            if (json) {
                ArrayNode arr = mapper.createArrayNode();
                for (VectorStore.Hit h : hits) {
                    arr.addObject().put("source", h.source()).put("title", h.title()).put("section", h.section())
                            .put("score", Math.round(h.score() * 10000) / 10000.0).put("text", h.text());
                }
                out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(arr));
            } else {
                int i = 1;
                for (VectorStore.Hit h : hits) {
                    out.printf("%d. %-42s %.3f  [%s]%n   %s%n", i++, h.source(), h.score(), h.section(), snippet(h.text()));
                }
            }
            return 0;
        }
    }

    private int runEval(Connection c, VectorStore store, Embedder embedder, ObjectMapper mapper) throws Exception {
        JsonNode cases = mapper.readTree(Files.readString(eval));
        if (!cases.isArray() || cases.isEmpty()) {
            err.println("search: " + eval + " must be a non-empty JSON array of {\"query\", \"expect\"}");
            return 2;
        }
        List<String> queries = new ArrayList<>();
        int idx = 0;
        for (JsonNode n : cases) {
            if (n.path("query").asText("").isBlank() || n.path("expect").asText("").isBlank()) {
                err.println("search: case " + idx + " in " + eval + " needs a non-empty \"query\" and \"expect\"");
                return 2;
            }
            queries.add(n.get("query").asText());
            idx++;
        }
        store.requireCompatible(c, embedder.model(), embedder.dimension());
        List<float[]> vectors = embedder.embed(queries);
        int hit1 = 0;
        int hit3 = 0;
        int i = 0;
        for (JsonNode n : cases) {
            String expect = n.path("expect").asText();
            List<VectorStore.Hit> hits = store.searchChecked(c, vectors.get(i++), Math.max(3, k));
            int rank = -1;
            for (int r = 0; r < hits.size(); r++) {
                if (hits.get(r).source().equals(expect)) {
                    rank = r + 1;
                    break;
                }
            }
            if (rank == 1) {
                hit1++;
            }
            if (rank >= 1 && rank <= 3) {
                hit3++;
            }
            String got = String.join(", ", hits.stream().limit(3).map(VectorStore.Hit::source).toList());
            out.printf("%-4s rank %-2s %-26s got: %s%n", rank >= 1 && rank <= 3 ? "ok" : "MISS",
                    rank < 0 ? "-" : Integer.toString(rank), expect, got);
        }
        int n = cases.size();
        out.printf("hit@1 %d/%d (%.0f%%)  hit@3 %d/%d (%.0f%%)  model %s%n", hit1, n, 100.0 * hit1 / n, hit3, n, 100.0 * hit3 / n, embedder.model());
        return hit3 == n ? 0 : 1;
    }

    private static String snippet(String text) {
        String one = text.replaceAll("\\s+", " ").strip();
        return one.length() > 140 ? one.substring(0, 140) + "..." : one;
    }
}
