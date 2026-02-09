package com.pipelinemd.doctor.kb;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

/**
 * Splits markdown runbooks into chunks at second-level headings. A section
 * longer than {@link #maxChars} is split further at blank lines, so every
 * chunk stays a readable unit and fits comfortably in an embedding request.
 */
public final class MarkdownChunker {
    private final int maxChars;

    public MarkdownChunker(int maxChars) {
        this.maxChars = maxChars;
    }

    public MarkdownChunker() {
        this(1500);
    }

    /** Every *.md file under dir, in path order. */
    public List<Chunk> chunkDirectory(Path dir) {
        if (!Files.isDirectory(dir)) {
            throw new IllegalArgumentException("runbooks directory not found: " + dir.toAbsolutePath());
        }
        List<Chunk> out = new ArrayList<>();
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path f : files.filter(p -> p.toString().endsWith(".md")).sorted().toList()) {
                String rel = dir.relativize(f).toString().replace('\\', '/');
                out.addAll(chunk(rel.substring(0, rel.length() - 3), Files.readString(f)));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out;
    }

    public List<Chunk> chunk(String source, String markdown) {
        String title = source;
        String section = "Overview";
        StringBuilder body = new StringBuilder();
        List<String[]> sections = new ArrayList<>();
        for (String line : markdown.split("\r?\n", -1)) {
            if (line.startsWith("# ") && title.equals(source)) {
                title = line.substring(2).strip();
                continue;
            }
            if (line.startsWith("## ")) {
                sections.add(new String[] {section, body.toString()});
                section = line.substring(3).strip();
                body.setLength(0);
                continue;
            }
            body.append(line).append('\n');
        }
        sections.add(new String[] {section, body.toString()});

        List<Chunk> chunks = new ArrayList<>();
        for (String[] s : sections) {
            for (String piece : split(s[1].strip())) {
                chunks.add(new Chunk(source, title, s[0], chunks.size(), piece));
            }
        }
        return chunks;
    }

    private List<String> split(String text) {
        List<String> out = new ArrayList<>();
        if (text.isEmpty()) {
            return out;
        }
        if (text.length() <= maxChars) {
            out.add(text);
            return out;
        }
        StringBuilder cur = new StringBuilder();
        for (String para : text.split("\n\\s*\n")) {
            if (cur.length() > 0 && cur.length() + para.length() + 2 > maxChars) {
                out.add(cur.toString().strip());
                cur.setLength(0);
            }
            cur.append(para).append("\n\n");
        }
        if (cur.length() > 0) {
            out.add(cur.toString().strip());
        }
        return out;
    }
}
