package com.pipelinemd.doctor.diagnose;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Turns a bundle into signals with fixed thresholds. Each signal keeps the
 * bundle paths it read, so the model can cite them and the validator can
 * check the citations. With a baseline bundle, a numeric signal is only
 * anomalous if it is also well above the baseline's value.
 */
public final class SignalExtractor {
    static final String USER_INDEX = "user_minute_rollups_user_minute_idx";
    static final Set<String> KNOWN_CLIENTS = Set.of("consumer", "doctor", "postgres-exporter", "ingest", "(none)");

    private final List<Signal> out = new ArrayList<>();
    private final Map<String, Double> baseline;
    private Bundle b;

    private SignalExtractor(Map<String, Double> baseline) {
        this.baseline = baseline;
    }

    public static List<Signal> extract(JsonNode bundle) {
        return extract(bundle, null);
    }

    public static List<Signal> extract(JsonNode bundle, JsonNode baselineBundle) {
        Map<String, Double> base = new HashMap<>();
        if (baselineBundle != null) {
            for (Signal s : new SignalExtractor(Map.of()).run(baselineBundle)) {
                base.put(s.id(), s.value());
            }
        }
        return new SignalExtractor(base).run(bundle);
    }

    private List<Signal> run(JsonNode bundle) {
        b = new Bundle(bundle);
        collectors();
        postgres();
        kafka();
        redis();
        pipeline();
        return out;
    }

    // ------------------------------------------------------------------ checks

    private void collectors() {
        JsonNode failed = b.at("failed");
        if (failed.isArray() && !failed.isEmpty()) {
            List<Ref> refs = new ArrayList<>();
            for (int i = 0; i < failed.size(); i++) {
                String name = failed.get(i).asText();
                refs.add(b.ref("collectors." + name + ".status"));
                refs.add(b.ref("collectors." + name + ".error"));
            }
            flag("collector_failed", "evidence collectors failed (" + join(failed) + ")", failed.size(), "", 0, 6, refs,
                    "diagnostic collector could not reach a system");
        }
    }

    private void postgres() {
        if (!b.ok("postgres")) {
            return;
        }
        String pg = Bundle.PG;
        // Index presence on the rollup table.
        JsonNode idx = b.at(pg + "indexes");
        boolean present = false;
        List<Ref> rollupIdx = new ArrayList<>();
        for (int i = 0; i < idx.size(); i++) {
            String name = idx.get(i).path("indexrelname").asText();
            if ("user_minute_rollups".equals(idx.get(i).path("relname").asText())) {
                rollupIdx.add(b.ref(pg + "indexes[" + i + "].indexrelname"));
            }
            if (USER_INDEX.equals(name)) {
                present = true;
            }
        }
        JsonNode tables = b.at(pg + "tables");
        for (int i = 0; i < tables.size(); i++) {
            if ("user_minute_rollups".equals(tables.get(i).path("relname").asText())) {
                rollupIdx.add(b.ref(pg + "tables[" + i + "].seq_scan"));
                rollupIdx.add(b.ref(pg + "tables[" + i + "].idx_scan"));
            }
        }
        flagIf(!present, "rollup_user_index_missing",
                "index " + USER_INDEX + " is not among the rollup table's indexes", 9, rollupIdx,
                "user_minute_rollups (user_id, minute) index missing, stats query cannot use an index on user_id");

        // Plan of the stats query.
        JsonNode top = b.at(pg + "top_queries");
        for (int i = 0; i < top.size(); i++) {
            if (top.get(i).path("query").asText().startsWith("SELECT minute, events")) {
                JsonNode scans = top.get(i).path("plan_summary").path("scans");
                boolean usesUserIdx = false;
                List<Ref> refs = new ArrayList<>();
                refs.add(b.ref(pg + "top_queries[" + i + "].mean_exec_ms"));
                for (int s = 0; s < scans.size(); s++) {
                    String where = pg + "top_queries[" + i + "].plan_summary.scans[" + s + "]";
                    refs.add(b.ref(where + ".node"));
                    if (scans.get(s).has("index")) {
                        refs.add(b.ref(where + ".index"));
                    }
                    usesUserIdx |= USER_INDEX.equals(scans.get(s).path("index").asText());
                }
                if (!scans.isEmpty()) {
                    flagIf(!usesUserIdx, "stats_plan_without_user_index",
                            "the per-user stats query's plan does not use " + USER_INDEX, 5, refs,
                            "stats query plan does not use the user_id index");
                }
                break;
            }
        }

        // Connections.
        String t = pg + "activity.totals.";
        threshold("pg_connections_used_pct", "share of max_connections in use", t + "used_pct", "%", 70,
                "Postgres connections near max_connections");
        threshold("pg_idle_in_transaction", "connections idle in transaction", t + "idle_in_transaction", "", 5,
                "many idle in transaction connections");
        threshold("pg_oldest_transaction_s", "age of the oldest open transaction", t + "oldest_transaction_s", "s", 60,
                "long-running open transactions");

        JsonNode rows = b.at(pg + "activity.by_application_and_state");
        Map<String, Integer> byApp = new HashMap<>();
        Map<String, List<Ref>> refsByApp = new HashMap<>();
        for (int i = 0; i < rows.size(); i++) {
            String app = rows.get(i).path("application_name").asText();
            if (app.isEmpty() || KNOWN_CLIENTS.contains(app)) {
                continue;
            }
            byApp.merge(app, rows.get(i).path("count").asInt(), Integer::sum);
            List<Ref> r = refsByApp.computeIfAbsent(app, k -> new ArrayList<>());
            String row = pg + "activity.by_application_and_state[" + i + "]";
            r.add(b.ref(row + ".application_name"));
            r.add(b.ref(row + ".state"));
            r.add(b.ref(row + ".count"));
            r.add(b.ref(row + ".oldest_transaction_s"));
        }
        String worst = byApp.entrySet().stream().max(Map.Entry.comparingByValue()).map(Map.Entry::getKey).orElse(null);
        if (worst != null) {
            numeric("pg_unknown_client_connections", "connections held by a client outside the pipeline (" + worst + ")",
                    byApp.get(worst), "", 5, refsByApp.get(worst), "unknown application holding many Postgres connections");
        }
    }

    private void kafka() {
        if (!b.ok("kafka")) {
            return;
        }
        JsonNode groups = b.at(Bundle.KAFKA + "consumer_groups");
        for (int i = 0; i < groups.size(); i++) {
            if (!"consumer".equals(groups.get(i).path("group").asText())) {
                continue;
            }
            String g = Bundle.KAFKA + "consumer_groups[" + i + "]";
            String state = groups.get(i).path("state").asText();
            flagIf(!"Stable".equalsIgnoreCase(state), "consumer_group_unstable",
                    "consumer group state is " + state + ", not Stable", 6,
                    List.of(b.ref(g + ".state"), b.ref(g + ".members")), "consumer group rebalancing, not stable");
        }
    }

    private void redis() {
        if (!b.ok("redis")) {
            return;
        }
        String r = Bundle.REDIS;
        String max = b.at(r + "config.maxmemory").asText("0");
        String policy = b.at(r + "config.maxmemory-policy").asText("noeviction");
        boolean evicting = !"0".equals(max) && !"noeviction".equals(policy);
        flagIf(evicting, "redis_eviction_policy_set",
                "Redis has maxmemory " + max + " with eviction policy " + policy, 5,
                List.of(b.ref(r + "config.maxmemory"), b.ref(r + "config.maxmemory-policy"),
                        b.ref(r + "info.memory.used_memory"), b.ref(r + "info.stats.evicted_keys")),
                "Redis maxmemory with an eviction policy evicts dedup keys");
    }

    private void pipeline() {
        prom("stats_p99_seconds", "GET /stats p99 latency", "stats_p99_seconds", "s", 0.15,
                "GET /stats latency high, stats endpoint slow");
        prom("rollup_seq_scans_per_s", "sequential scans per second on user_minute_rollups", "pg_rollups_seq_scan_rate", "/s", 0.5,
                "sequential scans on user_minute_rollups climbing");
        prom("consumer_lag", "consumer group lag (records)", "consumer_lag_total", "", 2000,
                "Kafka consumer group lag growing");
        lagGrowth();
        prom("consumer_batch_delay_seconds", "artificial per-batch delay set on the consumer", "consumer_batch_delay_seconds", "s", 0,
                "consumer batch delay set, consumer slow on purpose");
        prom("redis_evictions_per_s", "Redis keys evicted per second", "redis_evictions_rate", "/s", 0.1,
                "Redis evicted keys rising");
        prom("consumer_duplicates_per_s", "duplicates per second reaching the consumer", "consumer_duplicates_rate", "/s", 5,
                "duplicate events reaching the consumer");
        prom("pool_wait_per_acquire_s", "consumer pool wait per connection acquire", "consumer_pool_wait_per_acquire_seconds", "s", 0.05,
                "consumer connection pool waiting for connections");
        prom("consumer_db_errors_per_s", "consumer database errors per second", "consumer_db_error_rate", "/s", 0,
                "consumer database errors");
        prom("ingest_5xx_per_s", "ingest 5xx responses per second", "ingest_5xx_rate", "/s", 0.1,
                "ingest returning 503 errors");
        prom("ingest_dedup_errors_per_s", "ingest Redis dedup errors per second", "ingest_dedup_error_rate", "/s", 0,
                "ingest cannot reach Redis for dedup, OOM command not allowed");

        JsonNode up = b.at(Bundle.PROM + "targets_up.series");
        List<Ref> down = new ArrayList<>();
        for (int i = 0; i < up.size(); i++) {
            if (up.get(i).path("last").asDouble(1) == 0) {
                down.add(b.ref(Bundle.PROM + "targets_up.series[" + i + "].labels.job"));
                down.add(b.ref(Bundle.PROM + "targets_up.series[" + i + "].last"));
            }
        }
        flagIf(!down.isEmpty(), "scrape_targets_down", "Prometheus targets down", 4, down, "monitoring target down");
    }

    /** Lag growth over the last two minutes of the range, from the raw points. */
    private void lagGrowth() {
        String base = Bundle.PROM + "consumer_lag_total.series[0].values";
        JsonNode v = b.at(base);
        if (!v.isArray() || v.size() < 9) {
            return;
        }
        int last = v.size() - 1;
        int earlier = last - 8;
        double growth = v.get(last).get(1).asDouble() - v.get(earlier).get(1).asDouble();
        numeric("consumer_lag_growth_2m", "growth of consumer lag over the last two minutes", growth, "", 1000,
                List.of(b.ref(base + "[" + earlier + "][1]"), b.ref(base + "[" + last + "][1]")),
                "consumer lag increasing steadily");
    }

    // ------------------------------------------------------------------ helpers

    private void prom(String id, String title, String query, String unit, double threshold, String q) {
        String p = b.promLast(query);
        if (p != null) {
            numeric(id, title, b.at(p).asDouble(), unit, threshold, List.of(b.ref(p)), q);
        }
    }

    private void threshold(String id, String title, String path, String unit, double threshold, String q) {
        JsonNode n = b.at(path);
        if (n.isNumber()) {
            numeric(id, title, n.asDouble(), unit, threshold, List.of(b.ref(path)), q);
        }
    }

    private void numeric(String id, String title, double value, String unit, double threshold, List<Ref> refs, String q) {
        Double base = baseline.get(id);
        boolean over = value > threshold;
        if (over && base != null && base > 0) {
            over = value > 2 * base;
        }
        double severity = 0;
        if (over) {
            double ratio = threshold > 0 ? value / threshold : 1 + value * 10;
            severity = Math.min(10, 1 + Math.log(Math.max(1, ratio)) / Math.log(2));
        }
        out.add(new Signal(id, title, value, unit, threshold, base, over, severity, refs, q));
    }

    private void flagIf(boolean on, String id, String title, double severity, List<Ref> refs, String q) {
        out.add(new Signal(id, title, on ? 1 : 0, "", 0, baseline.get(id), on, on ? severity : 0, refs, q));
    }

    private void flag(String id, String title, double value, String unit, double threshold, double severity, List<Ref> refs, String q) {
        out.add(new Signal(id, title, value, unit, threshold, baseline.get(id), true, severity, refs, q));
    }

    private static String join(JsonNode arr) {
        List<String> s = new ArrayList<>();
        arr.forEach(n -> s.add(n.asText()));
        return String.join(", ", s);
    }
}
