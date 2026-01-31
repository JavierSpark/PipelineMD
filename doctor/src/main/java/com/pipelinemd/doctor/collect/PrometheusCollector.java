package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.Config;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A fixed set of range queries over the recent past, one per signal the faults
 * move. Each query is recorded with its series, and each series with its last,
 * min, max and mean, so the trimming stage can judge it without re-querying.
 */
public final class PrometheusCollector implements Collector {
    /** Name to PromQL. Kept in one place so the evidence keys are stable. */
    public static final Map<String, String> QUERIES = new LinkedHashMap<>();

    static {
        QUERIES.put("targets_up", "up");
        QUERIES.put("ingest_post_rate", "sum(rate(ingest_http_request_duration_seconds_count{route=\"/events\"}[1m]))");
        QUERIES.put("ingest_post_p99_seconds", "histogram_quantile(0.99, sum by (le) (rate(ingest_http_request_duration_seconds_bucket{route=\"/events\"}[1m])))");
        QUERIES.put("ingest_5xx_rate", "sum(rate(ingest_http_request_duration_seconds_count{route=\"/events\",code=~\"5..\"}[1m])) or vector(0)");
        QUERIES.put("ingest_dedup_error_rate", "sum(rate(ingest_errors_total{type=\"dedup\"}[1m])) or vector(0)");
        QUERIES.put("ingest_redis_duplicates_rate", "sum(rate(ingest_duplicates_dropped_total{where=\"redis\"}[1m])) or vector(0)");
        QUERIES.put("stats_p99_seconds", "histogram_quantile(0.99, sum by (le) (rate(consumer_http_request_duration_seconds_bucket{route=\"/stats/users/{id}\"}[1m])))");
        QUERIES.put("stats_query_p99_seconds", "histogram_quantile(0.99, sum by (le) (rate(consumer_stats_query_duration_seconds_bucket[1m])))");
        QUERIES.put("consumer_lag_total", "sum(kafka_consumergroup_lag{consumergroup=\"consumer\"})");
        QUERIES.put("consumer_lag_by_partition", "kafka_consumergroup_lag{consumergroup=\"consumer\"}");
        QUERIES.put("consumer_inserted_rate", "sum(rate(consumer_events_inserted_total[1m]))");
        QUERIES.put("consumer_duplicates_rate", "sum(rate(consumer_duplicates_total[1m]))");
        QUERIES.put("consumer_batch_delay_seconds", "consumer_batch_delay_seconds");
        QUERIES.put("consumer_batch_duration_avg_seconds", "rate(consumer_batch_duration_seconds_sum[1m]) / rate(consumer_batch_duration_seconds_count[1m])");
        QUERIES.put("consumer_db_error_rate", "sum(rate(consumer_db_errors_total[1m]))");
        QUERIES.put("consumer_pool_wait_per_acquire_seconds", "rate(consumer_db_pool_acquire_wait_seconds_total[1m]) / rate(consumer_db_pool_acquires_total[1m])");
        QUERIES.put("consumer_pool_acquired_conns", "consumer_db_pool_acquired_conns");
        QUERIES.put("pg_connections_total", "sum(pg_stat_activity_count)");
        QUERIES.put("pg_connections_by_application", "sum by (application_name) (pg_stat_activity_count{datname=\"pipeline\"})");
        QUERIES.put("pg_connections_by_state", "sum by (state) (pg_stat_activity_count{datname=\"pipeline\"})");
        QUERIES.put("pg_max_connections", "pg_settings_max_connections");
        QUERIES.put("pg_rollups_seq_scan_rate", "sum(rate(pg_stat_user_tables_seq_scan{relname=\"user_minute_rollups\"}[1m]))");
        QUERIES.put("pg_rollups_idx_scan_rate", "sum(rate(pg_stat_user_tables_idx_scan{relname=\"user_minute_rollups\"}[1m]))");
        QUERIES.put("pg_cache_hit_ratio", "sum(rate(pg_stat_database_blks_hit{datname=\"pipeline\"}[1m])) / (sum(rate(pg_stat_database_blks_hit{datname=\"pipeline\"}[1m])) + sum(rate(pg_stat_database_blks_read{datname=\"pipeline\"}[1m])))");
        QUERIES.put("redis_evictions_rate", "rate(redis_evicted_keys_total[1m])");
        QUERIES.put("redis_memory_used_bytes", "redis_memory_used_bytes");
        QUERIES.put("redis_memory_max_bytes", "redis_memory_max_bytes");
        QUERIES.put("redis_keys", "redis_db_keys{db=\"db0\"}");
    }

    private final Config cfg;
    private final ObjectMapper mapper;
    private final HttpClient http;
    private final Clock clock;

    public PrometheusCollector(Config cfg, ObjectMapper mapper, HttpClient http, Clock clock) {
        this.cfg = cfg;
        this.mapper = mapper;
        this.http = http;
        this.clock = clock;
    }

    @Override
    public String name() {
        return "prometheus";
    }

    @Override
    public JsonNode collect() {
        Instant end = clock.instant();
        Instant start = end.minus(cfg.promRange());
        ObjectNode out = mapper.createObjectNode();
        out.put("range_start", start.toString());
        out.put("range_end", end.toString());
        out.put("step_seconds", cfg.promStep().toSeconds());
        ObjectNode queries = out.putObject("queries");
        int failed = 0;
        for (Map.Entry<String, String> e : QUERIES.entrySet()) {
            ObjectNode q = queries.putObject(e.getKey());
            q.put("query", e.getValue());
            try {
                JsonNode result = rangeQuery(e.getValue(), start, end);
                q.set("series", summarize(result));
            } catch (Exception ex) {
                failed++;
                q.put("error", Bundler.describe(ex));
            }
        }
        out.put("queries_failed", failed);
        if (failed == QUERIES.size()) {
            throw new IllegalStateException("every Prometheus query failed; first error: "
                    + queries.elements().next().path("error").asText());
        }
        return out;
    }

    private JsonNode rangeQuery(String promql, Instant start, Instant end) throws IOException, InterruptedException {
        String url = cfg.promUrl() + "/api/v1/query_range?query=" + URLEncoder.encode(promql, StandardCharsets.UTF_8)
                + "&start=" + start.getEpochSecond() + "&end=" + end.getEpochSecond() + "&step=" + cfg.promStep().toSeconds();
        HttpRequest req = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofMillis(Math.max(1000, cfg.collectorTimeout().toMillis() / 2))).GET().build();
        HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
        if (resp.statusCode() != 200) {
            throw new IOException("HTTP " + resp.statusCode() + " from Prometheus: " + resp.body().strip());
        }
        JsonNode body = mapper.readTree(resp.body());
        if (!"success".equals(body.path("status").asText())) {
            throw new IOException("Prometheus error: " + body.path("error").asText());
        }
        return body.path("data").path("result");
    }

    /** One entry per series with labels, summary statistics and the raw points. */
    ArrayNode summarize(JsonNode result) {
        ArrayNode series = mapper.createArrayNode();
        for (JsonNode s : result) {
            ObjectNode node = series.addObject();
            node.set("labels", s.path("metric"));
            ArrayNode values = node.putArray("values");
            double min = Double.POSITIVE_INFINITY;
            double max = Double.NEGATIVE_INFINITY;
            double sum = 0;
            int n = 0;
            Double last = null;
            for (JsonNode v : s.path("values")) {
                double x;
                try {
                    x = Double.parseDouble(v.get(1).asText());
                } catch (NumberFormatException nfe) {
                    continue;
                }
                if (Double.isNaN(x) || Double.isInfinite(x)) {
                    continue;
                }
                ArrayNode pt = values.addArray();
                pt.add(v.get(0).asLong());
                pt.add(x);
                min = Math.min(min, x);
                max = Math.max(max, x);
                sum += x;
                n++;
                last = x;
            }
            node.put("points", n);
            if (n > 0) {
                node.put("last", last);
                node.put("min", min);
                node.put("max", max);
                node.put("mean", sum / n);
            }
        }
        return series;
    }
}
