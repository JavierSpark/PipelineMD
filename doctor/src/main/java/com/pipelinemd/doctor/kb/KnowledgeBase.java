package com.pipelinemd.doctor.kb;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipelinemd.doctor.Config;
import java.net.http.HttpClient;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;

/** Wiring shared by the index and search commands. */
public final class KnowledgeBase {
    private KnowledgeBase() {}

    public static Embedder embedder(Config cfg, ObjectMapper mapper) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        return new OpenAiEmbedder(cfg.embedBaseUrl(), cfg.embedModel(), cfg.embedApiKey(), cfg.embedDim(), http, mapper,
                Duration.ofSeconds(120));
    }

    /** A writable connection as the doctor role; it can only write in its own schema. */
    public static Connection connect(Config cfg) throws SQLException {
        var props = cfg.jdbcProperties();
        props.setProperty("readOnly", "false");
        props.setProperty("socketTimeout", "120");
        return DriverManager.getConnection(cfg.jdbcUrl(), props);
    }
}
