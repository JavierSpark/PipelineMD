package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.Config;
import java.net.URI;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.resps.Slowlog;

/**
 * Redis INFO (all sections, parsed), the memory settings that drive eviction,
 * DBSIZE, connected clients grouped by CLIENT SETNAME (ingest names itself),
 * and the slow log.
 */
public final class RedisCollector implements Collector {
    static final int SLOWLOG_ENTRIES = 25;

    private final Config cfg;
    private final ObjectMapper mapper;

    public RedisCollector(Config cfg, ObjectMapper mapper) {
        this.cfg = cfg;
        this.mapper = mapper;
    }

    @Override
    public String name() {
        return "redis";
    }

    @Override
    public JsonNode collect() {
        URI u = URI.create(cfg.redisUrl());
        int port = u.getPort() == -1 ? 6379 : u.getPort();
        int db = 0;
        if (u.getPath() != null && u.getPath().length() > 1) {
            db = Integer.parseInt(u.getPath().substring(1));
        }
        int ms = (int) Math.max(1000, cfg.collectorTimeout().toMillis() / 2);
        var client = DefaultJedisClientConfig.builder().clientName("doctor").database(db)
                .connectionTimeoutMillis(Math.min(ms, 5000)).socketTimeoutMillis(ms);
        if (u.getUserInfo() != null) {
            String[] up = u.getUserInfo().split(":", 2);
            if (up.length == 2) {
                client.password(up[1]);
                if (!up[0].isEmpty()) {
                    client.user(up[0]);
                }
            } else {
                client.password(up[0]);
            }
        }
        try (Jedis j = new Jedis(new HostAndPort(u.getHost(), port), client.build())) {
            ObjectNode out = mapper.createObjectNode();
            out.set("info", RedisInfo.parse(j.info(), mapper));
            ObjectNode config = out.putObject("config");
            for (String key : List.of("maxmemory", "maxmemory-policy", "slowlog-log-slower-than", "slowlog-max-len", "maxclients")) {
                Map<String, String> got = j.configGet(key);
                if (got != null) {
                    got.forEach(config::put);
                }
            }
            out.put("dbsize", j.dbSize());
            out.set("clients_by_name", clientsByName(j.clientList()));
            ArrayNode slow = out.putArray("slowlog");
            for (Slowlog s : j.slowlogGet(SLOWLOG_ENTRIES)) {
                ObjectNode e = slow.addObject();
                e.put("id", s.getId());
                e.put("timestamp", s.getTimeStamp());
                e.put("duration_us", s.getExecutionTime());
                String cmd = String.join(" ", s.getArgs());
                e.put("command", cmd.length() > 200 ? cmd.substring(0, 200) + "..." : cmd);
                e.put("client", s.getClientIpPort() == null ? "" : s.getClientIpPort().toString());
            }
            out.put("slowlog_len", j.slowlogLen());
            return out;
        }
    }

    /** Counts CLIENT LIST lines by their name= field; unnamed clients are "(none)". */
    ObjectNode clientsByName(String clientList) {
        java.util.TreeMap<String, Integer> counts = new java.util.TreeMap<>();
        for (String line : clientList.split("\r?\n")) {
            if (line.isBlank()) {
                continue;
            }
            String name = "(none)";
            for (String field : line.split(" ")) {
                if (field.startsWith("name=") && field.length() > 5) {
                    name = field.substring(5);
                }
            }
            counts.merge(name, 1, Integer::sum);
        }
        ObjectNode o = mapper.createObjectNode();
        counts.forEach(o::put);
        return o;
    }
}
