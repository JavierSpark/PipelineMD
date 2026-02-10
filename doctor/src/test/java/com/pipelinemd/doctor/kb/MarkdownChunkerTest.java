package com.pipelinemd.doctor.kb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MarkdownChunkerTest {
    @Test
    void splitsAtSectionsAndKeepsTitle() {
        String md = "# Missing index\n\nIntro text.\n\n## Symptoms\n\n- slow\n\n## Fixes\n\nRecreate it.\n";
        List<Chunk> cs = new MarkdownChunker().chunk("missing-index", md);
        assertEquals(3, cs.size());
        assertEquals("Overview", cs.get(0).section());
        assertEquals("Intro text.", cs.get(0).text());
        assertEquals("Symptoms", cs.get(1).section());
        assertEquals("Missing index", cs.get(2).title());
        assertEquals(2, cs.get(2).ordinal());
        assertTrue(cs.get(1).embeddingText().startsWith("Missing index\nSymptoms\n\n"));
    }

    @Test
    void emptySectionsAreSkippedAndLongOnesSplitAtParagraphs() {
        String para = "word ".repeat(40).strip();
        String md = "# T\n## Empty\n\n## Long\n\n" + para + "\n\n" + para + "\n\n" + para + "\n";
        List<Chunk> cs = new MarkdownChunker(450).chunk("t", md);
        assertEquals(2, cs.size(), "three 199-char paragraphs under a 450 limit make two chunks");
        assertTrue(cs.stream().allMatch(c -> c.section().equals("Long")));
        assertTrue(cs.stream().allMatch(c -> c.text().length() <= 450));
    }

    @Test
    void oversizedParagraphIsHardSplit() {
        String longLine = "token ".repeat(300).strip();              // ~1,800 chars, no newline
        String block = ("log line " + "x".repeat(60) + "\n").repeat(40); // ~2,800 chars, no blank line
        String noSpaces = "y".repeat(1000);
        List<Chunk> cs = new MarkdownChunker(400).chunk("t", "# T\n## S\n" + longLine + "\n\n" + block + "\n" + noSpaces);
        assertTrue(cs.size() > 5, "split into several chunks, got " + cs.size());
        for (Chunk c : cs) {
            assertTrue(c.text().length() <= 400, "chunk of " + c.text().length() + " chars");
        }
        String joined = String.join(" ", cs.stream().map(Chunk::text).toList()).replaceAll("\\s+", "");
        String original = (longLine + block + noSpaces).replaceAll("\\s+", "");
        assertEquals(original, joined, "no text lost or reordered");
    }

    @Test
    void hashChangesWithContent() {
        Chunk a = new Chunk("s", "T", "S", 0, "one");
        Chunk b = new Chunk("s", "T", "S", 0, "two");
        assertEquals(a.sha256(), new Chunk("s", "T", "S", 0, "one").sha256());
        assertNotEquals(a.sha256(), b.sha256());
    }

    @Test
    void walksDirectoryWithNestedSources(@TempDir Path dir) throws Exception {
        Files.createDirectories(dir.resolve("reference"));
        Files.writeString(dir.resolve("b.md"), "# B\n## S\nx\n");
        Files.writeString(dir.resolve("reference/a.md"), "# A\n## S\ny\n");
        Files.writeString(dir.resolve("notes.json"), "{}");
        List<Chunk> cs = new MarkdownChunker().chunkDirectory(dir);
        assertEquals(List.of("b", "reference/a"), cs.stream().map(Chunk::source).distinct().toList());
    }

    @Test
    void repoRunbooksAllHaveTheFourSections() throws Exception {
        Path dir = Path.of("..", "runbooks");
        org.junit.jupiter.api.Assumptions.assumeTrue(Files.isDirectory(dir), "runbooks directory not present");
        var bySource = new java.util.TreeMap<String, java.util.Set<String>>();
        for (Chunk c : new MarkdownChunker().chunkDirectory(dir)) {
            bySource.computeIfAbsent(c.source(), k -> new java.util.HashSet<>()).add(c.section());
        }
        for (var e : bySource.entrySet()) {
            if (e.getKey().startsWith("reference/")) {
                continue;
            }
            assertTrue(e.getValue().containsAll(List.of("Symptoms", "How to confirm", "Likely causes", "Fixes")),
                    e.getKey() + " has sections " + e.getValue());
        }
        assertTrue(bySource.size() >= 10, "expected at least ten documents, got " + bySource.keySet());
    }
}
