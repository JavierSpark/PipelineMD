package com.pipelinemd.doctor.kb;

/**
 * One retrievable piece of a runbook: a section (or part of a long section),
 * labelled with its document and heading so a hit can be traced back.
 *
 * @param source  path of the markdown file relative to the runbooks directory, without ".md"
 * @param title   the document's first-level heading
 * @param section the second-level heading the text sits under ("Overview" before the first one)
 * @param ordinal position of the chunk within its document, from 0
 * @param text    the chunk body
 */
public record Chunk(String source, String title, String section, int ordinal, String text) {
    /** The string that gets embedded: title and section give the vector context. */
    public String embeddingText() {
        return title + "\n" + section + "\n\n" + text;
    }

    public String sha256() {
        try {
            var md = java.security.MessageDigest.getInstance("SHA-256");
            byte[] h = md.digest(embeddingText().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(h);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
