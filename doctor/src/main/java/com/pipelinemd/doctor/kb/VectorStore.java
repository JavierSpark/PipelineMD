package com.pipelinemd.doctor.kb;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runbook chunks and their vectors in pgvector: one table in the doctor's own
 * schema, the only place the doctor writes. Every row records the embedding
 * model and dimension it was built with. If either differs from the
 * configuration, {@link #index} drops and rebuilds the table rather than
 * mixing vectors from two models, and {@link #search} refuses to run.
 */
public final class VectorStore {
    /** Nearest chunks considered per search before grouping by document. */
    static final int CANDIDATES = 200;

    private final String chunks;

    /** Table {@code <schema>.<prefix>runbook_chunks}. */
    public VectorStore(String schema, String prefix) {
        if (!schema.matches("[a-z_][a-z0-9_]*") || !prefix.matches("[a-z0-9_]*")) {
            throw new IllegalArgumentException("bad schema or table prefix");
        }
        this.chunks = schema + "." + prefix + "runbook_chunks";
    }

    public VectorStore() {
        this("doctor", "");
    }

    public record Meta(String model, int dimension, long chunks) {}

    public record IndexResult(boolean rebuilt, String reason, int total, int embedded, int unchanged, int deleted) {}

    public record Hit(String source, String title, String section, int ordinal, String text, double score) {}

    /**
     * The model and dimension the stored vectors were built with, or null if
     * nothing is indexed. Rows built with more than one model (which index
     * never produces) also count as no usable index.
     */
    public Meta meta(Connection c) throws SQLException {
        if (!tableExists(c)) {
            return null;
        }
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT model, dim, count(*) FROM " + chunks + " GROUP BY model, dim")) {
            if (!rs.next()) {
                return null;
            }
            Meta m = new Meta(rs.getString(1), rs.getInt(2), rs.getLong(3));
            return rs.next() ? null : m;
        }
    }

    /** Throws unless the index exists and was built with this model and dimension. */
    public Meta requireCompatible(Connection c, String model, int dimension) throws SQLException {
        Meta m = meta(c);
        if (m == null) {
            throw new IllegalStateException("no runbook index yet; run `doctor index` first");
        }
        if (!m.model().equals(model) || m.dimension() != dimension) {
            throw new IllegalStateException("index was built with " + m.model() + " (" + m.dimension()
                    + " dimensions) but the configuration uses " + model + " (" + dimension + "); run `doctor index` to rebuild");
        }
        return m;
    }

    /**
     * Brings the index in line with chunks: embeds only new or changed chunks
     * (by content hash), deletes chunks that no longer exist, and rebuilds
     * everything when the model or dimension changed or when forced.
     */
    public IndexResult index(Connection c, List<Chunk> all, Embedder embedder, boolean force) throws Exception {
        if (all.isEmpty()) {
            throw new IllegalArgumentException("no chunks to index; refusing to empty the existing index");
        }
        Meta m = meta(c);
        String reason = null;
        if (force) {
            reason = "forced";
        } else if (m == null) {
            reason = "no index yet";
        } else if (!m.model().equals(embedder.model())) {
            reason = "model changed from " + m.model() + " to " + embedder.model();
        } else if (m.dimension() != embedder.dimension()) {
            reason = "dimension changed from " + m.dimension() + " to " + embedder.dimension();
        }
        final boolean rebuild = reason != null;
        final String why = reason;

        Map<String, String> existing = rebuild ? Map.of() : storedHashes(c);
        List<Chunk> toEmbed = new ArrayList<>();
        Map<String, Chunk> wanted = new LinkedHashMap<>();
        for (Chunk ch : all) {
            String key = key(ch.source(), ch.ordinal());
            wanted.put(key, ch);
            if (!ch.sha256().equals(existing.get(key))) {
                toEmbed.add(ch);
            }
        }
        // Embed before touching the database, so a failing endpoint leaves the index as it was.
        List<float[]> vectors = embedder.embed(toEmbed.stream().map(Chunk::embeddingText).toList());

        return inTransaction(c, () -> {
            try (Statement st = c.createStatement()) {
                if (rebuild) {
                    st.execute("DROP TABLE IF EXISTS " + chunks);
                    st.execute("""
                            CREATE TABLE %s (
                              source text NOT NULL, title text NOT NULL, section text NOT NULL, ordinal int NOT NULL,
                              content text NOT NULL, content_sha256 text NOT NULL,
                              model text NOT NULL, dim int NOT NULL, embedding public.vector(%d) NOT NULL,
                              indexed_at timestamptz NOT NULL DEFAULT now(),
                              PRIMARY KEY (source, ordinal))""".formatted(chunks, embedder.dimension()));
                    if (embedder.dimension() <= 2000) {
                        st.execute("CREATE INDEX ON " + chunks + " USING hnsw (embedding public.vector_cosine_ops)");
                    }
                }
            }
            int deleted = 0;
            if (!rebuild) {
                try (PreparedStatement del = c.prepareStatement("DELETE FROM " + chunks + " WHERE source = ? AND ordinal = ?")) {
                    for (String key : existing.keySet()) {
                        if (!wanted.containsKey(key)) {
                            String[] p = splitKey(key);
                            del.setString(1, p[0]);
                            del.setInt(2, Integer.parseInt(p[1]));
                            deleted += del.executeUpdate();
                        }
                    }
                }
            }
            try (PreparedStatement up = c.prepareStatement("""
                    INSERT INTO %s (source, title, section, ordinal, content, content_sha256, model, dim, embedding)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::public.vector)
                    ON CONFLICT (source, ordinal) DO UPDATE SET title = EXCLUDED.title, section = EXCLUDED.section,
                      content = EXCLUDED.content, content_sha256 = EXCLUDED.content_sha256, model = EXCLUDED.model,
                      dim = EXCLUDED.dim, embedding = EXCLUDED.embedding, indexed_at = now()""".formatted(chunks))) {
                for (int i = 0; i < toEmbed.size(); i++) {
                    Chunk ch = toEmbed.get(i);
                    up.setString(1, ch.source());
                    up.setString(2, ch.title());
                    up.setString(3, ch.section());
                    up.setInt(4, ch.ordinal());
                    up.setString(5, ch.text());
                    up.setString(6, ch.sha256());
                    up.setString(7, embedder.model());
                    up.setInt(8, embedder.dimension());
                    up.setString(9, literal(vectors.get(i)));
                    up.addBatch();
                }
                up.executeBatch();
            }
            return new IndexResult(rebuild, why, all.size(), toEmbed.size(), all.size() - toEmbed.size(), deleted);
        });
    }

    /**
     * The best-matching runbooks for a query vector: each document appears
     * once, with its closest chunk. Score is cosine similarity (1 is
     * identical). Checks compatibility first; see {@link #searchChecked} to
     * skip that when the caller already did.
     */
    public List<Hit> search(Connection c, float[] query, String model, int k) throws SQLException {
        requireCompatible(c, model, query.length);
        return searchChecked(c, query, k);
    }

    /** {@link #search} without the compatibility check, for callers that ran {@link #requireCompatible} once. */
    public List<Hit> searchChecked(Connection c, float[] query, int k) throws SQLException {
        if (k < 1) {
            throw new IllegalArgumentException("k must be at least 1, got " + k);
        }
        return inTransaction(c, () -> {
            // The HNSW index returns at most hnsw.ef_search rows (default 40)
            // whatever the LIMIT; raise it for this transaction so the nearest
            // CANDIDATES chunks really are that many once the planner uses it.
            try (Statement st = c.createStatement()) {
                st.execute("SET LOCAL hnsw.ef_search = " + CANDIDATES);
            }
            List<Hit> hits = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement("""
                    SELECT source, title, section, ordinal, content, 1 - dist AS score FROM (
                      SELECT DISTINCT ON (source) source, title, section, ordinal, content, dist
                      FROM (SELECT source, title, section, ordinal, content, embedding <=> ?::public.vector AS dist
                            FROM %s ORDER BY dist LIMIT %d) nearest
                      ORDER BY source, dist) best
                    ORDER BY dist LIMIT ?""".formatted(chunks, CANDIDATES))) {
                ps.setString(1, literal(query));
                ps.setInt(2, k);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        hits.add(new Hit(rs.getString(1), rs.getString(2), rs.getString(3), rs.getInt(4), rs.getString(5), rs.getDouble(6)));
                    }
                }
            }
            return hits;
        });
    }

    @FunctionalInterface
    private interface Work<T> {
        T run() throws Exception;
    }

    /**
     * Runs work in a transaction. If the caller already has one open
     * (autocommit off), the work joins it and the caller decides when to
     * commit; otherwise this opens one, commits it, and restores autocommit
     * whatever happens.
     */
    private static <T> T inTransaction(Connection c, Work<T> work) throws SQLException {
        boolean own = c.getAutoCommit();
        try {
            if (own) {
                c.setAutoCommit(false);
            }
            T result = work.run();
            if (own) {
                c.commit();
            }
            return result;
        } catch (Exception e) {
            if (own) {
                try {
                    c.rollback();
                } catch (SQLException suppressed) {
                    e.addSuppressed(suppressed);
                }
            }
            if (e instanceof SQLException se) {
                throw se;
            }
            if (e instanceof RuntimeException re) {
                throw re;
            }
            throw new SQLException(e.getMessage(), e);
        } finally {
            if (own) {
                c.setAutoCommit(true);
            }
        }
    }

    private Map<String, String> storedHashes(Connection c) throws SQLException {
        Map<String, String> out = new HashMap<>();
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT source, ordinal, content_sha256 FROM " + chunks)) {
            while (rs.next()) {
                out.put(key(rs.getString(1), rs.getInt(2)), rs.getString(3));
            }
        }
        return out;
    }

    private boolean tableExists(Connection c) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            ps.setString(1, chunks);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static String key(String source, int ordinal) {
        return source + "\u0000" + ordinal;
    }

    private static String[] splitKey(String key) {
        return key.split("\u0000", 2);
    }

    /** pgvector text form: [x,y,...]. */
    static String literal(float[] v) {
        StringBuilder sb = new StringBuilder(v.length * 10).append('[');
        for (int i = 0; i < v.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(v[i]);
        }
        return sb.append(']').toString();
    }
}
