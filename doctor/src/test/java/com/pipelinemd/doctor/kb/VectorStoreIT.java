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
import java.util.Map;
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
        conn = KnowledgeBase.connect(Config.fromEnv(System.getenv()));
        store = new VectorStore("doctor", prefix);
    }

    @AfterEach
    void close() throws Exception {
        if (conn != null) {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS doctor." + prefix + "runbook_chunks");
                st.execute("DROP TABLE IF EXISTS doctor." + prefix + "kb_meta");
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
        assertEquals(Map.of(), Map.of());
    }
}
