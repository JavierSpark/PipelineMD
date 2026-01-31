package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Parses the text of Redis INFO into {section: {key: value}}, numbers typed as numbers. */
public final class RedisInfo {
    private RedisInfo() {}

    public static ObjectNode parse(String info, ObjectMapper mapper) {
        ObjectNode out = mapper.createObjectNode();
        ObjectNode section = out.putObject("other");
        for (String raw : info.split("\r?\n")) {
            String line = raw.strip();
            if (line.isEmpty()) {
                continue;
            }
            if (line.startsWith("#")) {
                section = out.putObject(line.substring(1).strip().toLowerCase());
                continue;
            }
            int i = line.indexOf(':');
            if (i <= 0) {
                continue;
            }
            String key = line.substring(0, i);
            String value = line.substring(i + 1);
            if (value.matches("-?\\d+")) {
                try {
                    section.put(key, Long.parseLong(value));
                    continue;
                } catch (NumberFormatException ignored) {
                    // falls through to string
                }
            } else if (value.matches("-?\\d+\\.\\d+")) {
                section.put(key, Double.parseDouble(value));
                continue;
            }
            section.put(key, value);
        }
        if (out.get("other").isEmpty()) {
            out.remove("other");
        }
        return out;
    }
}
