package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.Config;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Set;

/**
 * Postgres evidence over a single read-only connection as the {@code doctor}
 * role: top statements with generic plans, table and index statistics,
 * connection states grouped by application and state, locks, database
 * counters and the settings that matter for the four faults.
 */
public final class PostgresCollector implements Collector {
    static final int TOP_QUERIES = 15;
    static final int QUERY_TEXT_CHARS = 2000;
    // Only read statements: EXPLAIN of DML needs the write privilege the doctor role does not have.
    private static final Set<String> PLANNABLE = Set.of("select", "with", "values", "table");

    private final Config cfg;
    private final ObjectMapper mapper;

    public PostgresCollector(Config cfg, ObjectMapper mapper) {
        this.cfg = cfg;
        this.mapper = mapper;
    }

    @Override
    public String name() {
        return "postgres";
    }

    @Override
    public JsonNode collect() throws Exception {
        try (Connection conn = DriverManager.getConnection(cfg.jdbcUrl(), cfg.jdbcProperties())) {
            conn.setReadOnly(true);
            conn.setAutoCommit(true);
            try (Statement st = conn.createStatement()) {
                st.execute("SET statement_timeout = " + Math.max(1000, cfg.collectorTimeout().toMillis() / 2));
                st.execute("SET default_transaction_read_only = on");
            }
            ObjectNode out = mapper.createObjectNode();
            out.set("server", rows(conn, """
                    SELECT version() AS version, now() AS now, current_database() AS database,
                           current_user AS role, pg_postmaster_start_time() AS started_at
                    """).get(0));
            out.set("settings", settings(conn));
            out.set("activity", activity(conn));
            out.set("locks", rows(conn, """
                    SELECT mode, granted, count(*) AS count FROM pg_locks
                    WHERE locktype IN ('relation','transactionid','tuple') GROUP BY 1,2 ORDER BY 3 DESC
                    """));
            out.set("database", rows(conn, """
                    SELECT numbackends, xact_commit, xact_rollback, blks_read, blks_hit,
                           round(100.0 * blks_hit / nullif(blks_hit + blks_read, 0), 2) AS cache_hit_pct,
                           tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted,
                           conflicts, temp_files, temp_bytes, deadlocks, stats_reset,
                           pg_database_size(datname) AS size_bytes
                    FROM pg_stat_database WHERE datname = current_database()
                    """).get(0));
            out.set("tables", rows(conn, """
                    SELECT relname, seq_scan, seq_tup_read, idx_scan, idx_tup_fetch,
                           round(100.0 * idx_scan / nullif(seq_scan + idx_scan, 0), 2) AS idx_scan_pct,
                           n_live_tup, n_dead_tup, n_tup_ins, n_tup_upd, n_tup_del,
                           last_autovacuum, last_autoanalyze,
                           pg_total_relation_size(relid) AS total_bytes, pg_relation_size(relid) AS heap_bytes
                    FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC
                    """));
            out.set("indexes", rows(conn, """
                    SELECT s.relname, s.indexrelname, s.idx_scan, s.idx_tup_read, s.idx_tup_fetch,
                           pg_relation_size(s.indexrelid) AS bytes, i.indexdef,
                           x.indisvalid AS valid, x.indisprimary AS primary_key
                    FROM pg_stat_user_indexes s
                    JOIN pg_indexes i ON i.schemaname = s.schemaname AND i.indexname = s.indexrelname
                    JOIN pg_index x ON x.indexrelid = s.indexrelid
                    ORDER BY s.relname, s.indexrelname
                    """));
            out.set("top_queries", topQueries(conn));
            return out;
        }
    }

    private ObjectNode settings(Connection conn) throws SQLException {
        ObjectNode o = mapper.createObjectNode();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("""
                SELECT name, setting, unit FROM pg_settings WHERE name IN (
                  'max_connections','reserved_connections','superuser_reserved_connections',
                  'shared_buffers','work_mem','effective_cache_size','random_page_cost',
                  'idle_in_transaction_session_timeout','statement_timeout','lock_timeout',
                  'autovacuum','track_io_timing','shared_preload_libraries','server_version')
                """)) {
            while (rs.next()) {
                String unit = rs.getString("unit");
                o.put(rs.getString("name"), unit == null ? rs.getString("setting") : rs.getString("setting") + " " + unit);
            }
        }
        return o;
    }

    private ObjectNode activity(Connection conn) throws SQLException {
        ObjectNode a = mapper.createObjectNode();
        a.set("totals", rows(conn, """
                SELECT count(*) FILTER (WHERE backend_type = 'client backend') AS client_backends,
                       count(*) FILTER (WHERE state = 'active') AS active,
                       count(*) FILTER (WHERE state = 'idle') AS idle,
                       count(*) FILTER (WHERE state LIKE 'idle in transaction%') AS idle_in_transaction,
                       count(*) FILTER (WHERE wait_event_type = 'Lock') AS waiting_on_lock,
                       (SELECT setting::int FROM pg_settings WHERE name = 'max_connections') AS max_connections,
                       (SELECT setting::int FROM pg_settings WHERE name = 'reserved_connections') AS reserved_connections,
                       (SELECT setting::int FROM pg_settings WHERE name = 'superuser_reserved_connections') AS superuser_reserved_connections,
                       round(100.0 * count(*) FILTER (WHERE backend_type = 'client backend')
                             / (SELECT setting::int FROM pg_settings WHERE name = 'max_connections'), 1) AS used_pct,
                       coalesce(max(extract(epoch FROM now() - xact_start)) FILTER (WHERE xact_start IS NOT NULL), 0) AS oldest_transaction_s
                FROM pg_stat_activity
                """).get(0));
        a.set("by_application_and_state", rows(conn, """
                SELECT coalesce(nullif(application_name, ''), '(none)') AS application_name,
                       coalesce(usename, '(none)') AS usename,
                       coalesce(state, '(none)') AS state,
                       coalesce(wait_event_type, '') AS wait_event_type,
                       count(*) AS count,
                       round(coalesce(max(extract(epoch FROM now() - xact_start)), 0)::numeric, 1) AS oldest_transaction_s,
                       round(coalesce(max(extract(epoch FROM now() - state_change)), 0)::numeric, 1) AS oldest_in_state_s
                FROM pg_stat_activity
                WHERE backend_type = 'client backend'
                GROUP BY 1, 2, 3, 4 ORDER BY count DESC, 1, 3
                """));
        a.set("oldest_transactions", rows(conn, """
                SELECT pid, coalesce(nullif(application_name, ''), '(none)') AS application_name, usename, state,
                       wait_event_type, wait_event,
                       round(extract(epoch FROM now() - xact_start)::numeric, 1) AS transaction_age_s,
                       round(extract(epoch FROM now() - state_change)::numeric, 1) AS in_state_s,
                       left(query, 200) AS query
                FROM pg_stat_activity
                WHERE backend_type = 'client backend' AND xact_start IS NOT NULL AND pid <> pg_backend_pid()
                ORDER BY xact_start LIMIT 5
                """));
        return a;
    }

    private ArrayNode topQueries(Connection conn) throws SQLException {
        ArrayNode top = mapper.createArrayNode();
        ArrayNode stats = rows(conn, """
                SELECT s.queryid, r.rolname AS role, s.calls, round(s.total_exec_time::numeric, 2) AS total_exec_ms,
                       round(s.mean_exec_time::numeric, 3) AS mean_exec_ms, round(s.max_exec_time::numeric, 2) AS max_exec_ms,
                       s.rows, s.shared_blks_hit, s.shared_blks_read, s.temp_blks_written,
                       round(s.shared_blk_read_time::numeric, 2) AS shared_blk_read_ms, left(s.query, %d) AS query
                FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid
                WHERE s.dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                  AND r.rolname <> current_user
                ORDER BY s.total_exec_time DESC LIMIT %d
                """.formatted(QUERY_TEXT_CHARS, TOP_QUERIES));
        for (JsonNode row : stats) {
            ObjectNode q = (ObjectNode) row;
            String sql = q.path("query").asText("");
            if (plannable(sql)) {
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("EXPLAIN (GENERIC_PLAN, FORMAT JSON) " + sql)) {
                    if (rs.next()) {
                        JsonNode plan = mapper.readTree(rs.getString(1));
                        q.set("plan_summary", PlanSummary.summarize(plan, mapper));
                        q.set("plan", plan);
                    }
                } catch (SQLException | java.io.IOException e) {
                    q.put("plan_error", e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage().split("\n")[0]);
                }
            }
            top.add(q);
        }
        return top;
    }

    static boolean plannable(String sql) {
        String s = sql.strip().toLowerCase(Locale.ROOT);
        if (s.isEmpty() || s.startsWith("explain")) {
            return false;
        }
        int end = 0;
        while (end < s.length() && Character.isLetter(s.charAt(end))) {
            end++;
        }
        return PLANNABLE.contains(s.substring(0, end));
    }

    /** Every row of a query as an array of objects, column names as keys. */
    private ArrayNode rows(Connection conn, String sql) throws SQLException {
        ArrayNode arr = mapper.createArrayNode();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                ObjectNode row = arr.addObject();
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    Object v = rs.getObject(i);
                    String col = md.getColumnLabel(i);
                    switch (v) {
                        case null -> row.putNull(col);
                        case Boolean b -> row.put(col, b);
                        case Integer n -> row.put(col, n);
                        case Long n -> row.put(col, n);
                        case Short n -> row.put(col, n);
                        case Double d -> row.put(col, d);
                        case Float f -> row.put(col, f);
                        case java.math.BigDecimal d -> row.put(col, d);
                        default -> row.put(col, v.toString());
                    }
                }
            }
        }
        if (arr.isEmpty()) {
            arr.addObject();
        }
        return arr;
    }
}
