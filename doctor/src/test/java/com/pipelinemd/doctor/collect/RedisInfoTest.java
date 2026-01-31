package com.pipelinemd.doctor.collect;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class RedisInfoTest {
    @Test
    void parsesSectionsAndTypes() {
        String info = "# Server\r\nredis_version:7.4.2\r\nuptime_in_seconds:12\r\n\r\n# Memory\r\n"
                + "used_memory:3437320\r\nmem_fragmentation_ratio:1.52\r\nmaxmemory_policy:noeviction\r\n"
                + "# Stats\r\nevicted_keys:0\r\n# Keyspace\r\ndb0:keys=16651,expires=16651,avg_ttl=86000000\r\n";
        ObjectNode o = RedisInfo.parse(info, new ObjectMapper());
        assertEquals("7.4.2", o.at("/server/redis_version").asText());
        assertTrue(o.at("/server/uptime_in_seconds").isIntegralNumber());
        assertEquals(3437320L, o.at("/memory/used_memory").asLong());
        assertEquals(1.52, o.at("/memory/mem_fragmentation_ratio").asDouble(), 1e-9);
        assertEquals("noeviction", o.at("/memory/maxmemory_policy").asText());
        assertEquals(0, o.at("/stats/evicted_keys").asInt());
        assertEquals("keys=16651,expires=16651,avg_ttl=86000000", o.at("/keyspace/db0").asText());
        assertFalse(o.has("other"));
    }

    @Test
    void groupsClientsByName() {
        RedisCollector rc = new RedisCollector(com.pipelinemd.doctor.Config.fromEnv(java.util.Map.of()), new ObjectMapper());
        String list = "id=3 addr=172.18.0.5:40000 name=ingest age=10 cmd=set\n"
                + "id=4 addr=172.18.0.5:40002 name=ingest age=10 cmd=set\n"
                + "id=5 addr=172.18.0.9:50000 name= age=1 cmd=info\n"
                + "id=6 addr=172.18.0.7:50010 name=doctor age=0 cmd=client|list\n";
        ObjectNode o = rc.clientsByName(list);
        assertEquals(2, o.get("ingest").asInt());
        assertEquals(1, o.get("(none)").asInt());
        assertEquals(1, o.get("doctor").asInt());
    }
}
