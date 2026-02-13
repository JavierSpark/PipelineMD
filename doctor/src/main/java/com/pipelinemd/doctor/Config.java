package com.pipelinemd.doctor;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;

/**
 * Doctor settings, all from environment variables. Defaults point at the host
 * ports of the compose stack; the compose service overrides them with
 * in-network addresses.
 */
public record Config(
        String pgUrl,
        String kafkaBootstrap,
        String redisUrl,
        String promUrl,
        Duration collectorTimeout,
        Path outDir,
        Duration promRange,
        Duration promStep,
        String embedBaseUrl,
        String embedModel,
        String embedApiKey,
        int embedDim,
        Path runbooksDir,
        String llmBaseUrl,
        String llmModel,
        String llmApiKey,
        boolean llmJsonMode,
        Duration llmTimeout,
        int evidenceTokenBudget,
        int runbookTokenBudget) {

    public static Config fromEnv(Map<String, String> env) {
        return new Config(
                env.getOrDefault("PG_URL", "postgres://doctor:doctor@localhost:5432/pipeline"),
                env.getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092"),
                env.getOrDefault("REDIS_URL", "redis://localhost:6379/0"),
                env.getOrDefault("PROM_URL", "http://localhost:9090"),
                Duration.ofSeconds(parseLong(env, "DOCTOR_COLLECT_TIMEOUT", 20)),
                Path.of(env.getOrDefault("DOCTOR_OUT_DIR", "evidence")),
                Duration.ofMinutes(parseLong(env, "DOCTOR_PROM_RANGE_MINUTES", 15)),
                Duration.ofSeconds(parseLong(env, "DOCTOR_PROM_STEP_SECONDS", 15)),
                stripSlash(env.getOrDefault("EMBED_BASE_URL", "http://localhost:11434/v1")),
                env.getOrDefault("EMBED_MODEL", "nomic-embed-text"),
                env.getOrDefault("EMBED_API_KEY", ""),
                (int) parseLong(env, "EMBED_DIM", 768),
                Path.of(env.getOrDefault("RUNBOOKS_DIR", "runbooks")),
                stripSlash(env.getOrDefault("LLM_BASE_URL", "http://localhost:11434/v1")),
                env.getOrDefault("LLM_MODEL", "qwen2.5:7b-instruct"),
                env.getOrDefault("LLM_API_KEY", ""),
                !"false".equalsIgnoreCase(env.getOrDefault("LLM_JSON_MODE", "true").trim()),
                Duration.ofSeconds(parseLong(env, "LLM_TIMEOUT_SECONDS", 180)),
                (int) parseLong(env, "EVIDENCE_TOKEN_BUDGET", 3000),
                (int) parseLong(env, "RUNBOOK_TOKEN_BUDGET", 1500));
    }

    private static String stripSlash(String s) {
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    private static long parseLong(Map<String, String> env, String key, long def) {
        String v = env.get(key);
        if (v == null || v.isBlank()) {
            return def;
        }
        try {
            long n = Long.parseLong(v.trim());
            if (n <= 0) {
                throw new IllegalArgumentException(key + " must be positive, got " + v);
            }
            return n;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + ": not a number: " + v, e);
        }
    }

    /** JDBC form of {@link #pgUrl} ({@code postgres://user:pass@host:port/db?x=y}). */
    public String jdbcUrl() {
        URI u = pgUri();
        int port = u.getPort() == -1 ? 5432 : u.getPort();
        String db = u.getPath() == null || u.getPath().length() <= 1 ? "pipeline" : u.getPath().substring(1);
        String q = u.getRawQuery() == null ? "" : "?" + u.getRawQuery();
        return "jdbc:postgresql://" + u.getHost() + ":" + port + "/" + db + q;
    }

    /** User, password and the doctor's application_name for the JDBC connection. */
    public Properties jdbcProperties() {
        Properties p = new Properties();
        String info = pgUri().getRawUserInfo();
        if (info != null) {
            int i = info.indexOf(':');
            p.setProperty("user", decode(i < 0 ? info : info.substring(0, i)));
            if (i >= 0) {
                p.setProperty("password", decode(info.substring(i + 1)));
            }
        }
        p.setProperty("ApplicationName", "doctor");
        p.setProperty("readOnly", "true");
        // Simple query protocol: the collector sends plain SQL with no bind
        // parameters, and EXPLAIN (GENERIC_PLAN) needs the $n placeholders of
        // pg_stat_statements text to reach the server untouched.
        p.setProperty("preferQueryMode", "simple");
        p.setProperty("connectTimeout", "5");
        p.setProperty("socketTimeout", Long.toString(Math.max(1, collectorTimeout.toSeconds())));
        return p;
    }

    private URI pgUri() {
        URI u = URI.create(pgUrl);
        if (u.getHost() == null) {
            throw new IllegalArgumentException("PG_URL must look like postgres://user:pass@host:port/db, got " + pgUrl);
        }
        return u;
    }

    private static String decode(String s) {
        return URLDecoder.decode(s, StandardCharsets.UTF_8);
    }
}
