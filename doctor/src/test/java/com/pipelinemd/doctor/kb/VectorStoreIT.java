package com.pipelinemd.doctor.kb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.pipelinemd.doctor.Config;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Against the compose Postgres as the doctor role, with a deterministic
 * bag-of-words embedder so results are predictable. Runs only when
 * DOCTOR_INTEGRATION is set (make test-integration does that).
 */
class VectorStoreIT {
    private Connection conn;
    private final String prefix = "it" + System.nanoTime() % 100000 + "_";
    private VectorStore store;

    /** Hashes words into a small vector; texts sharing words are close. */
    static final class WordEmbedder implements Embedder {
        final String model;
        final int dim;
        int calls;
        int texts;

        WordEmbedder(String model, int dim) {
            this.model = model;
            this.dim = dim;
        }

        public String model() { return model; }
        public int dimension() { return dim; }

        public List<float[]> embed(List<String> in) {
            calls++;
            texts += in.size();
            List<float[]> out = new ArrayList<>();
            for (String t : in) {
                float[] v = new float[dim];
                for (String w : t.toLowerCase().split("\\W+")) {
                    if (w.length() > 2) {
                        v[Math.floorMod(w.hashCode(), dim)] += 1;
                    }
                }
                v[0] += 0.01f;
                out.add(v);
            }
            return out;
        }
    }

    @BeforeEach
    void open() throws Exception {
        Assumptions.assumeTrue(System.getenv("DOCTOR_INTEGRATION") != null, "set DOCTOR_INTEGRATION to run");
        // Always as the doctor role, so missing grants show up here. PG_URL is
        // not used: the Go integration tests point it at the superuser.
        String url = System.getenv().getOrDefault("DOCTOR_IT_PG_URL", "postgres://doctor:doctor@localhost:5432/pipeline");
        conn = KnowledgeBase.connect(Config.fromEnv(java.util.Map.of("PG_URL", url)));
        store = new VectorStore("doctor", prefix);
    }

    @AfterEach
    void close() throws Exception {
        if (conn != null) {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS doctor." + prefix + "runbook_chunks");
            }
            conn.close();
        }
    }

    private static List<Chunk> corpus(String extra) {
        MarkdownChunker ch = new MarkdownChunker();
        List<Chunk> all = new ArrayList<>();
        all.addAll(ch.chunk("disk", "# Disk\n## Symptoms\nslow disk iostat await storage latency\n## Fixes\nfaster storage\n"));
        all.addAll(ch.chunk("index", "# Index\n## Symptoms\nsequential scan rollups seq_scan climbing\n## Fixes\ncreate index concurrently" + extra + "\n"));
        all.addAll(ch.chunk("redis", "# Redis\n## Symptoms\nevicted keys maxmemory duplicates\n## Fixes\nraise maxmemory\n"));
        return all;
    }

    @Test
    void indexesSearchesUpdatesIncrementallyAndRebuildsOnModelChange() throws Exception {
        WordEmbedder e = new WordEmbedder("words-v1", 64);
        VectorStore.IndexResult r = store.index(conn, corpus(""), e, false);
        assertTrue(r.rebuilt());
        assertEquals(6, r.embedded());
        assertEquals(new VectorStore.Meta("words-v1", 64, 6), store.meta(conn));

        List<VectorStore.Hit> hits = store.search(conn, e.embed(List.of("seq_scan climbing on rollups")).get(0), "words-v1", 3);
        assertEquals("index", hits.get(0).source());
        assertEquals(3, hits.size(), "one hit per document");
        assertTrue(hits.get(0).score() > hits.get(1).score());

        // Same content: nothing re-embedded.
        r = store.index(conn, corpus(""), e, false);
        assertFalse(r.rebuilt());
        assertEquals(0, r.embedded());
        assertEquals(6, r.unchanged());

        // One section changed, one document removed.
        List<Chunk> changed = new ArrayList<>(corpus(" then analyze").stream().filter(c -> !c.source().equals("redis")).toList());
        r = store.index(conn, changed, e, false);
        assertEquals(1, r.embedded());
        assertEquals(2, r.deleted());
        assertEquals(4, store.meta(conn).chunks());

        // Different model or dimension: search refuses, index rebuilds.
        WordEmbedder e2 = new WordEmbedder("words-v2", 32);
        assertThrows(IllegalStateException.class,
                () -> store.search(conn, e2.embed(List.of("x")).get(0), "words-v2", 3));
        r = store.index(conn, corpus(""), e2, false);
        assertTrue(r.rebuilt());
        assertTrue(r.reason().contains("model changed from words-v1 to words-v2"), r.reason());
        assertEquals(new VectorStore.Meta("words-v2", 32, 6), store.meta(conn));
    }

    @Test
    void searchSeesPastTheHnswDefaultCandidateLimit() throws Exception {
        // 60 near-identical chunks of one document crowd the nearest 40; the
        // second document must still be found when the HNSW index is used.
        MarkdownChunker ch = new MarkdownChunker();
        List<Chunk> all = new ArrayList<>();
        StringBuilder crowd = new StringBuilder("# Crowd\n");
        for (int i = 0; i < 60; i++) {
            crowd.append("## S").append(i).append("\nalpha beta gamma\n");
        }
        all.addAll(ch.chunk("crowd", crowd.toString()));
        all.addAll(ch.chunk("other", "# Other\n## S\nalpha delta epsilon\n"));
        WordEmbedder e = new WordEmbedder("words-v1", 64);
        store.index(conn, all, e, false);
        try (Statement st = conn.createStatement()) {
            st.execute("SET enable_seqscan = off");
        }
        try {
            List<VectorStore.Hit> hits = store.search(conn, e.embed(List.of("alpha beta gamma")).get(0), "words-v1", 5);
            assertEquals(List.of("crowd", "other"), hits.stream().map(VectorStore.Hit::source).toList());
        } finally {
            try (Statement st = conn.createStatement()) {
                st.execute("RESET enable_seqscan");
            }
        }
    }

    @Test
    void emptyCorpusIsRefusedAndKeepsTheIndex() throws Exception {
        WordEmbedder e = new WordEmbedder("words-v1", 64);
        store.index(conn, corpus(""), e, false);
        assertThrows(IllegalArgumentException.class, () -> store.index(conn, List.of(), e, false));
        assertEquals(6, store.meta(conn).chunks());
    }

    @Test
    void searchJoinsACallerTransactionWithoutCommittingIt() throws Exception {
        WordEmbedder e = new WordEmbedder("words-v1", 64);
        store.index(conn, corpus(""), e, false);
        conn.setAutoCommit(false);
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TEMP TABLE caller_work (x int) ON COMMIT DROP");
            st.execute("INSERT INTO caller_work VALUES (1)");
        }
        store.search(conn, e.embed(List.of("seq_scan rollups")).get(0), "words-v1", 2);
        assertFalse(conn.getAutoCommit(), "search must not change the caller's autocommit mode");
        try (Statement st = conn.createStatement(); var rs = st.executeQuery("SELECT count(*) FROM caller_work")) {
            rs.next();
            assertEquals(1, rs.getInt(1), "caller's uncommitted work is still there, so search did not commit it");
        }
        conn.rollback();
        conn.setAutoCommit(true);
        assertThrows(IllegalArgumentException.class, () -> store.searchChecked(conn, new float[64], 0));
        assertTrue(conn.getAutoCommit());
    }

    @Test
    void failingEmbedderLeavesIndexUntouched() throws Exception {
        WordEmbedder e = new WordEmbedder("words-v1", 64);
        store.index(conn, corpus(""), e, false);
        Embedder broken = new Embedder() {
            public String model() { return "words-v1"; }
            public int dimension() { return 64; }
            public List<float[]> embed(List<String> t) throws Exception { throw new java.io.IOException("endpoint down"); }
        };
        assertThrows(java.io.IOException.class, () -> store.index(conn, corpus(" changed"), broken, false));
        assertEquals(6, store.meta(conn).chunks());
    }
}
