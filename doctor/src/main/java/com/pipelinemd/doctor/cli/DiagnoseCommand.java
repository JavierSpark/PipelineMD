package com.pipelinemd.doctor.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.pipelinemd.doctor.Config;
import com.pipelinemd.doctor.collect.Bundler;
import com.pipelinemd.doctor.collect.Collector;
import com.pipelinemd.doctor.collect.Collectors;
import com.pipelinemd.doctor.diagnose.ChatClient;
import com.pipelinemd.doctor.diagnose.Diagnoser;
import com.pipelinemd.doctor.diagnose.OpenAiChatClient;
import com.pipelinemd.doctor.diagnose.PlanRenderer;
import com.pipelinemd.doctor.diagnose.Retriever;
import com.pipelinemd.doctor.diagnose.Signal;
import com.pipelinemd.doctor.kb.Embedder;
import com.pipelinemd.doctor.kb.KnowledgeBase;
import com.pipelinemd.doctor.kb.VectorStore;
import java.io.PrintStream;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiFunction;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/** {@code doctor diagnose}: collect, trim, retrieve, ask the model, validate, write the improvement plan. */
@Command(name = "diagnose", mixinStandardHelpOptions = true,
        description = "Collect evidence, trim it to the anomalies, retrieve runbooks and ask the configured model for the root cause.")
public final class DiagnoseCommand implements Callable<Integer> {
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);

    @Option(names = "--bundle", description = "Diagnose an existing evidence bundle instead of collecting a new one")
    Path bundleFile;

    @Option(names = "--baseline", description = "A bundle from a healthy run; numeric signals must also be well above it to count")
    Path baselineFile;

    @Option(names = "--dry-run", description = "Stop before the model call: print the trimmed evidence, retrieved runbooks and prompt")
    boolean dryRun;

    @Option(names = "--json", description = "Print the improvement plan as JSON instead of markdown")
    boolean json;

    @Option(names = "--budget", description = "Evidence token budget (default: $EVIDENCE_TOKEN_BUDGET or 3000)")
    Integer budget;

    @Option(names = "--no-retrieval", description = "Do not search the runbook index")
    boolean noRetrieval;

    @Option(names = "--out-dir", description = "Where to write the improvement plan, bundle and markdown (default: $DOCTOR_OUT_DIR or ./evidence)")
    Path outDir;

    // Injection points for tests.
    Map<String, String> env = System.getenv();
    BiFunction<Config, ObjectMapper, List<Collector>> collectors = Collectors::all;
    ChatClient chat;
    Retriever retriever;
    Clock clock = Clock.systemUTC();
    PrintStream out = System.out;
    PrintStream err = System.err;

    @Override
    public Integer call() throws Exception {
        Config cfg = Config.fromEnv(env);
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        int evidenceBudget = budget == null ? cfg.evidenceTokenBudget() : budget;
        Path dir = outDir == null ? cfg.outDir() : outDir;
        String stamp = STAMP.format(clock.instant());
        Files.createDirectories(dir);

        JsonNode bundle;
        if (bundleFile != null) {
            bundle = mapper.readTree(Files.readString(bundleFile));
        } else {
            err.println("collecting evidence...");
            bundle = new Bundler(mapper, clock).run(collectors.apply(cfg, mapper), cfg.collectorTimeout());
            Path b = dir.resolve("evidence-" + stamp + ".json");
            Files.writeString(b, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(bundle) + "\n");
            err.println("wrote " + b);
        }
        JsonNode baseline = baselineFile == null ? null : mapper.readTree(Files.readString(baselineFile));

        Connection kbConn = null;
        try {
            Retriever r = retriever;
            if (r == null && !noRetrieval) {
                try {
                    kbConn = KnowledgeBase.connect(cfg);
                    Embedder embedder = KnowledgeBase.embedder(cfg, mapper);
                    VectorStore store = new VectorStore();
                    final Connection c = kbConn;
                    store.requireCompatible(c, embedder.model(), embedder.dimension());
                    r = (text, k) -> store.searchChecked(c, embedder.embed(List.of(text)).get(0), k);
                } catch (Exception e) {
                    err.println("runbook retrieval unavailable: " + e.getMessage());
                    final String why = e.getMessage();
                    r = (text, k) -> {
                        throw new IllegalStateException(why);
                    };
                }
            }
            ChatClient model = chat != null ? chat : new OpenAiChatClient(cfg.llmBaseUrl(), cfg.llmModel(), cfg.llmApiKey(),
                    cfg.llmJsonMode(), cfg.llmTimeout(), HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build(), mapper);
            Diagnoser d = new Diagnoser(mapper, model, r, clock);

            if (dryRun) {
                Diagnoser.Prepared p = d.prepare(bundle, baseline, evidenceBudget, cfg.runbookTokenBudget());
                out.println("# Signals");
                for (Signal s : p.signals()) {
                    out.printf("%-4s %-32s %12s  threshold %s%s%n", s.anomalous() ? "!!" : "ok", s.id(),
                            fmt(s.value()) + s.unit(), fmt(s.threshold()) + s.unit(),
                            s.anomalous() ? String.format("  severity %.1f", s.severity()) : "");
                }
                out.printf("%n# Trimmed evidence (%d of %d tokens, %d anomalies kept, %d omitted)%n",
                        p.trimmed().tokens(), evidenceBudget, p.trimmed().kept().size(), p.trimmed().omitted());
                out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(p.trimmed().evidence()));
                out.println("\n# Retrieval");
                p.retrievalQueries().forEach(q -> out.println("query: " + q));
                if (p.retrievalError() != null) {
                    out.println("unavailable: " + p.retrievalError());
                }
                p.runbooks().forEach(h -> out.printf("hit:   %s / %s (%.3f)%n", h.source(), h.section(), h.score()));
                Path prompt = dir.resolve("prompt-" + stamp + ".txt");
                StringBuilder sb = new StringBuilder();
                for (ChatClient.Message m : p.messages()) {
                    sb.append("=== ").append(m.role()).append(" ===\n").append(m.content()).append("\n\n");
                }
                Files.writeString(prompt, sb.toString());
                out.println("\nprompt written to " + prompt + " (model " + model.model() + " at " + cfg.llmBaseUrl() + " not called)");
                return 0;
            }

            err.println("asking " + model.model() + " at " + cfg.llmBaseUrl() + "...");
            ObjectNode plan = d.diagnose(bundle, baseline, evidenceBudget, cfg.runbookTokenBudget());
            if (bundleFile != null) {
                ((ObjectNode) plan.get("meta")).put("bundle_file", bundleFile.toString());
            }
            Path planJson = dir.resolve("diagnosis-" + stamp + ".json");
            Path planMd = dir.resolve("diagnosis-" + stamp + ".md");
            String md = PlanRenderer.markdown(plan);
            Files.writeString(planJson, mapper.writerWithDefaultPrettyPrinter().writeValueAsString(plan) + "\n");
            Files.writeString(planMd, md);
            out.println(json ? mapper.writerWithDefaultPrettyPrinter().writeValueAsString(plan) : md);
            err.println("wrote " + planJson + " and " + planMd);
            return plan.path("meta").has("llm_errors") && plan.path("findings").isEmpty()
                    && "unknown".equals(plan.path("fault_class").asText()) ? 3 : 0;
        } finally {
            if (kbConn != null) {
                kbConn.close();
            }
        }
    }

    private static String fmt(double v) {
        return v == Math.rint(v) && Math.abs(v) < 1e12 ? Long.toString((long) v) : String.format("%.4g", v);
    }
}
