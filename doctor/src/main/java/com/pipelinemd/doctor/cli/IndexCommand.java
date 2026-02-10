package com.pipelinemd.doctor.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipelinemd.doctor.Config;
import com.pipelinemd.doctor.kb.Chunk;
import com.pipelinemd.doctor.kb.Embedder;
import com.pipelinemd.doctor.kb.KnowledgeBase;
import com.pipelinemd.doctor.kb.MarkdownChunker;
import com.pipelinemd.doctor.kb.VectorStore;
import java.io.PrintStream;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/** {@code doctor index}: chunk the runbooks, embed them and store them in pgvector. */
@Command(name = "index", mixinStandardHelpOptions = true,
        description = "Chunk the runbooks, embed them with the configured model and store them in pgvector.")
public final class IndexCommand implements Callable<Integer> {
    @Option(names = "--dir", description = "Runbooks directory (default: $RUNBOOKS_DIR or ./runbooks)")
    Path dir;

    @Option(names = "--force", description = "Rebuild the whole index even if the model and dimension are unchanged")
    boolean force;

    Map<String, String> env = System.getenv();
    PrintStream out = System.out;

    @Override
    public Integer call() throws Exception {
        Config cfg = Config.fromEnv(env);
        Path root = dir == null ? cfg.runbooksDir() : dir;
        List<Chunk> chunks = new MarkdownChunker().chunkDirectory(root);
        if (chunks.isEmpty()) {
            throw new IllegalArgumentException("no markdown runbooks found in " + root.toAbsolutePath()
                    + "; check --dir or RUNBOOKS_DIR (the existing index was left as it was)");
        }
        long docs = chunks.stream().map(Chunk::source).distinct().count();
        Embedder embedder = KnowledgeBase.embedder(cfg, new ObjectMapper());
        out.printf("indexing %d chunks from %d documents in %s with %s (%d dims) at %s%n",
                chunks.size(), docs, root, embedder.model(), embedder.dimension(), cfg.embedBaseUrl());
        long t0 = System.nanoTime();
        try (Connection c = KnowledgeBase.connect(cfg)) {
            VectorStore.IndexResult r = new VectorStore().index(c, chunks, embedder, force);
            out.printf("%s: %d embedded, %d unchanged, %d deleted, %d total in %.1fs%n",
                    r.rebuilt() ? "rebuilt (" + r.reason() + ")" : "updated",
                    r.embedded(), r.unchanged(), r.deleted(), r.total(), (System.nanoTime() - t0) / 1e9);
        }
        return 0;
    }
}
