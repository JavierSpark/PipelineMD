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
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.BiFunction;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/** {@code doctor collect}: write one JSON evidence bundle. */
@Command(name = "collect", mixinStandardHelpOptions = true,
        description = "Collect evidence from Postgres, Kafka, Redis and Prometheus into one JSON bundle.")
public final class CollectCommand implements Callable<Integer> {
    private static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC);

    @Option(names = {"-o", "--out"}, description = "Output file; '-' for stdout. Default: $DOCTOR_OUT_DIR/evidence-<utc timestamp>.json")
    String out;

    @Option(names = "--timeout", description = "Per-collector timeout in seconds (default: $DOCTOR_COLLECT_TIMEOUT or 20)")
    Long timeoutSeconds;

    @Option(names = "--only", split = ",", description = "Run only these collectors (postgres, kafka, redis, prometheus)")
    Set<String> only;

    @Option(names = "--compact", description = "Single-line JSON instead of pretty-printed")
    boolean compact;

    // Injection points for tests.
    Map<String, String> env = System.getenv();
    BiFunction<Config, ObjectMapper, List<Collector>> factory = Collectors::all;
    Clock clock = Clock.systemUTC();
    PrintStream stdout = System.out;
    PrintStream stderr = System.err;

    @Override
    public Integer call() throws Exception {
        Config cfg = Config.fromEnv(env);
        Duration timeout = timeoutSeconds == null ? cfg.collectorTimeout() : Duration.ofSeconds(timeoutSeconds);
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        List<Collector> collectors = factory.apply(cfg, mapper);
        if (only != null && !only.isEmpty()) {
            collectors = collectors.stream().filter(c -> only.contains(c.name())).toList();
            if (collectors.isEmpty()) {
                stderr.println("collect: --only matched no collector");
                return 2;
            }
        }
        ObjectNode bundle = new Bundler(mapper, clock).run(collectors, timeout);
        for (var it = bundle.path("collectors").fields(); it.hasNext(); ) {
            var e = it.next();
            JsonNode r = e.getValue();
            String status = r.path("status").asText();
            stderr.printf("%-11s %-8s %5d ms%s%n", e.getKey(), status, r.path("duration_ms").asLong(),
                    r.hasNonNull("error") ? "  " + r.get("error").asText() : "");
        }
        var writer = compact ? mapper.writer() : mapper.writerWithDefaultPrettyPrinter();
        if ("-".equals(out)) {
            stdout.println(writer.writeValueAsString(bundle));
            return 0;
        }
        Path path = out == null ? cfg.outDir().resolve("evidence-" + STAMP.format(clock.instant()) + ".json") : Path.of(out);
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }
        Files.writeString(path, writer.writeValueAsString(bundle) + System.lineSeparator());
        stderr.println("wrote " + path + (bundle.path("ok").asBoolean() ? "" : "  (some collectors failed; see the bundle)"));
        return 0;
    }
}
