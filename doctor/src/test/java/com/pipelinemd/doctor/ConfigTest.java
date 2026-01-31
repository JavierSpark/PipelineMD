package com.pipelinemd.doctor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConfigTest {
    @Test
    void defaultsPointAtHostPorts() {
        Config c = Config.fromEnv(Map.of());
        assertEquals("jdbc:postgresql://localhost:5432/pipeline", c.jdbcUrl());
        assertEquals("doctor", c.jdbcProperties().getProperty("user"));
        assertEquals("doctor", c.jdbcProperties().getProperty("password"));
        assertEquals("doctor", c.jdbcProperties().getProperty("ApplicationName"));
        assertEquals("simple", c.jdbcProperties().getProperty("preferQueryMode"));
        assertEquals("localhost:9092", c.kafkaBootstrap());
        assertEquals("http://localhost:9090", c.promUrl());
        assertEquals(Duration.ofSeconds(20), c.collectorTimeout());
        assertEquals(Duration.ofMinutes(15), c.promRange());
    }

    @Test
    void parsesPostgresUrlWithParamsAndEncodedPassword() {
        Config c = Config.fromEnv(Map.of("PG_URL", "postgres://doc:p%40ss@db.internal/evidence?sslmode=disable"));
        assertEquals("jdbc:postgresql://db.internal:5432/evidence?sslmode=disable", c.jdbcUrl());
        assertEquals("doc", c.jdbcProperties().getProperty("user"));
        assertEquals("p@ss", c.jdbcProperties().getProperty("password"));
    }

    @Test
    void rejectsBadNumbersAndUrls() {
        assertThrows(IllegalArgumentException.class, () -> Config.fromEnv(Map.of("DOCTOR_COLLECT_TIMEOUT", "soon")));
        assertThrows(IllegalArgumentException.class, () -> Config.fromEnv(Map.of("DOCTOR_COLLECT_TIMEOUT", "0")));
        assertThrows(IllegalArgumentException.class, () -> Config.fromEnv(Map.of("PG_URL", "not a url")).jdbcUrl());
    }
}
