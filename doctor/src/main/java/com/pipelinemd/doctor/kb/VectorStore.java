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
 * Runbook chunks and their vectors in pgvector, inside the doctor's own
 * schema (the only place the doctor writes). A one-row meta table records
 * the embedding model and dimension the vectors were built with; if either
 * differs from the configuration, {@link #index} drops and rebuilds the
 * table rather than mixing vectors from two models, and {@link #search}
 * refuses to run.
 */
public final class VectorStore {
    private final String schema;
    private final String chunks;
    private final String meta;

    /** Tables {@code <schema>.<prefix>chunks} and {@code <schema>.<prefix>meta}. */
    public VectorStore(String schema, String prefix) {
        if (!schema.matches("[a-z_][a-z0-9_]*") || !prefix.matches("[a-z0-9_]*")) {
            throw new IllegalArgumentException("bad schema or table prefix");
        }
        this.schema = schema;
        this.chunks = schema + "." + prefix + "runbook_chunks";
        this.meta = schema + "." + prefix + "kb_meta";
    }

    public VectorStore() {
        this("doctor", "");
    }

    public record Meta(String model, int dimension, long chunks) {}

    public record IndexResult(boolean rebuilt, String reason, int total, int embedded, int unchanged, int deleted) {}

    public record Hit(String source, String title, String section, int ordinal, String text, double score) {}

    /** The model and dimension the stored vectors were built with, or null if nothing is indexed. */
    public Meta meta(Connection c) throws SQLException {
        if (!tableExists(c, meta)) {
            return null;
        }
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT model, dim, (SELECT count(*) FROM " + chunks + ") FROM " + meta)) {
            return rs.next() ? new Meta(rs.getString(1), rs.getInt(2), rs.getLong(3)) : null;
        }
    }

    /**
     * Brings the index in line with chunks: embeds only new or changed chunks
     * (by content hash), deletes chunks that no longer exist, and rebuilds
     * everything when the model or dimension changed or when forced.
     */
    public IndexResult index(Connection c, List<Chunk> all, Embedder embedder, boolean force) throws Exception {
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
        boolean rebuild = reason != null;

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

        boolean auto = c.getAutoCommit();
        c.setAutoCommit(false);
        try (Statement st = c.createStatement()) {
            if (rebuild) {
                st.execute("DROP TABLE IF EXISTS " + chunks);
                st.execute("DROP TABLE IF EXISTS " + meta);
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
                st.execute("CREATE TABLE " + meta + " (model text NOT NULL, dim int NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())");
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO " + meta + " (model, dim) VALUES (?, ?)")) {
                    ps.setString(1, embedder.model());
                    ps.setInt(2, embedder.dimension());
                    ps.executeUpdate();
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
            st.execute("UPDATE " + meta + " SET updated_at = now()");
            c.commit();
            return new IndexResult(rebuild, reason, all.size(), toEmbed.size(), all.size() - toEmbed.size(), deleted);
        } catch (Exception e) {
            c.rollback();
            throw e;
        } finally {
            c.setAutoCommit(auto);
        }
    }

    /**
     * The best-matching runbooks for a query vector: each document appears
     * once, with its closest chunk. Score is cosine similarity (1 is identical).
     */
    public List<Hit> search(Connection c, float[] query, String model, int k) throws SQLException {
        Meta m = meta(c);
        if (m == null) {
            throw new IllegalStateException("no runbook index yet; run `doctor index` first");
        }
        if (!m.model().equals(model) || m.dimension() != query.length) {
            throw new IllegalStateException("index was built with " + m.model() + " (" + m.dimension()
                    + " dimensions) but the configuration uses " + model + " (" + query.length + "); run `doctor index` to rebuild");
        }
        List<Hit> hits = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("""
                SELECT source, title, section, ordinal, content, score FROM (
                  SELECT DISTINCT ON (source) source, title, section, ordinal, content,
                         1 - (embedding <=> ?::public.vector) AS score
                  FROM (SELECT * FROM %s ORDER BY embedding <=> ?::public.vector LIMIT 200) nearest
                  ORDER BY source, embedding <=> ?::public.vector) best
                ORDER BY score DESC LIMIT ?""".formatted(chunks))) {
            String v = literal(query);
            ps.setString(1, v);
            ps.setString(2, v);
            ps.setString(3, v);
            ps.setInt(4, k);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    hits.add(new Hit(rs.getString(1), rs.getString(2), rs.getString(3), rs.getInt(4), rs.getString(5), rs.getDouble(6)));
                }
            }
        }
        return hits;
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

    private boolean tableExists(Connection c, String qualified) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            ps.setString(1, qualified);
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

    public String schema() {
        return schema;
    }
}
