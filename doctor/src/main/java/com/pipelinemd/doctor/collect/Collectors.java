package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipelinemd.doctor.Config;
import java.net.http.HttpClient;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

/** The standard set of collectors for a configuration. */
public final class Collectors {
    private Collectors() {}

    public static List<Collector> all(Config cfg, ObjectMapper mapper) {
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        return List.of(
                new PostgresCollector(cfg, mapper),
                new KafkaCollector(cfg, mapper),
                new RedisCollector(cfg, mapper),
                new PrometheusCollector(cfg, mapper, http, Clock.systemUTC()));
    }
}
