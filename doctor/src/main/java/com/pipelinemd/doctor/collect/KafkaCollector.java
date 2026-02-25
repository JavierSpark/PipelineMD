package com.pipelinemd.doctor.collect;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.pipelinemd.doctor.Config;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

/**
 * Cluster, topic and consumer group evidence from the Kafka AdminClient:
 * partition leaders and ISR, log end offsets, and per-partition lag for every
 * consumer group (end offset minus committed offset).
 */
public final class KafkaCollector implements Collector {
    private final Config cfg;
    private final ObjectMapper mapper;

    public KafkaCollector(Config cfg, ObjectMapper mapper) {
        this.cfg = cfg;
        this.mapper = mapper;
    }

    @Override
    public String name() {
        return "kafka";
    }

    @Override
    public JsonNode collect() throws Exception {
        Properties p = new Properties();
        p.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, cfg.kafkaBootstrap());
        p.put(AdminClientConfig.CLIENT_ID_CONFIG, "doctor");
        int ms = (int) Math.max(1000, cfg.collectorTimeout().toMillis() / 2);
        p.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, ms);
        p.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, ms);
        p.put(AdminClientConfig.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, Math.min(ms, 5000));
        long wait = cfg.collectorTimeout().toMillis();
        try (AdminClient admin = AdminClient.create(p)) {
            ObjectNode out = mapper.createObjectNode();
            var cluster = admin.describeCluster();
            ObjectNode clusterNode = out.putObject("cluster");
            clusterNode.put("cluster_id", cluster.clusterId().get(wait, TimeUnit.MILLISECONDS));
            var controller = cluster.controller().get(wait, TimeUnit.MILLISECONDS);
            clusterNode.put("controller", controller == null ? -1 : controller.id());
            ArrayNode nodes = clusterNode.putArray("brokers");
            cluster.nodes().get(wait, TimeUnit.MILLISECONDS).forEach(n -> nodes.add(n.id() + "@" + n.host() + ":" + n.port()));

            List<String> topicNames = admin.listTopics().names().get(wait, TimeUnit.MILLISECONDS).stream()
                    .filter(t -> !t.startsWith("__")).sorted().toList();
            Map<String, TopicDescription> topics = admin.describeTopics(topicNames).allTopicNames().get(wait, TimeUnit.MILLISECONDS);
            Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
            Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
            for (TopicDescription td : topics.values()) {
                for (TopicPartitionInfo pi : td.partitions()) {
                    TopicPartition tp = new TopicPartition(td.name(), pi.partition());
                    latest.put(tp, OffsetSpec.latest());
                    earliest.put(tp, OffsetSpec.earliest());
                }
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> end = admin.listOffsets(latest).all().get(wait, TimeUnit.MILLISECONDS);
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> begin = admin.listOffsets(earliest).all().get(wait, TimeUnit.MILLISECONDS);

            ArrayNode topicsNode = out.putArray("topics");
            for (String name : topicNames) {
                TopicDescription td = topics.get(name);
                ObjectNode t = topicsNode.addObject();
                t.put("name", name);
                t.put("partitions", td.partitions().size());
                long total = 0;
                ArrayNode parts = t.putArray("partition_detail");
                for (TopicPartitionInfo pi : td.partitions().stream().sorted(Comparator.comparingInt(TopicPartitionInfo::partition)).toList()) {
                    TopicPartition tp = new TopicPartition(name, pi.partition());
                    ObjectNode pn = parts.addObject();
                    pn.put("partition", pi.partition());
                    pn.put("leader", pi.leader() == null ? -1 : pi.leader().id());
                    pn.put("replicas", pi.replicas().size());
                    pn.put("isr", pi.isr().size());
                    long e = end.containsKey(tp) ? end.get(tp).offset() : -1;
                    long b = begin.containsKey(tp) ? begin.get(tp).offset() : -1;
                    pn.put("earliest_offset", b);
                    pn.put("end_offset", e);
                    if (e >= 0 && b >= 0) {
                        total += e - b;
                    }
                }
                t.put("retained_records", total);
            }

            ArrayNode groupsNode = out.putArray("consumer_groups");
            List<String> groupIds = new ArrayList<>();
            for (ConsumerGroupListing g : admin.listConsumerGroups().all().get(wait, TimeUnit.MILLISECONDS)) {
                groupIds.add(g.groupId());
            }
            groupIds.sort(Comparator.naturalOrder());
            Map<String, ConsumerGroupDescription> descs = groupIds.isEmpty() ? Map.of()
                    : admin.describeConsumerGroups(groupIds).all().get(wait, TimeUnit.MILLISECONDS);
            for (String gid : groupIds) {
                ConsumerGroupDescription d = descs.get(gid);
                ObjectNode g = groupsNode.addObject();
                g.put("group", gid);
                g.put("state", d == null ? "unknown" : d.groupState().toString());
                g.put("members", d == null ? 0 : d.members().size());
                g.put("coordinator", d == null || d.coordinator() == null ? -1 : d.coordinator().id());
                if (d != null) {
                    ArrayNode members = g.putArray("member_detail");
                    d.members().forEach(m -> {
                        ObjectNode mn = members.addObject();
                        mn.put("client_id", m.clientId());
                        mn.put("host", m.host());
                        mn.put("assigned_partitions", m.assignment().topicPartitions().size());
                    });
                }
                Map<TopicPartition, OffsetAndMetadata> committed =
                        admin.listConsumerGroupOffsets(gid).partitionsToOffsetAndMetadata().get(wait, TimeUnit.MILLISECONDS);
                long totalLag = 0;
                Map<String, Long> lagByTopic = new TreeMap<>();
                ArrayNode lag = g.putArray("lag_by_partition");
                for (TopicPartition tp : committed.keySet().stream()
                        .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition)).toList()) {
                    OffsetAndMetadata om = committed.get(tp);
                    long c = om == null ? -1 : om.offset();
                    long e = end.containsKey(tp) ? end.get(tp).offset() : -1;
                    long l = (c >= 0 && e >= 0) ? Math.max(0, e - c) : -1;
                    ObjectNode ln = lag.addObject();
                    ln.put("topic", tp.topic());
                    ln.put("partition", tp.partition());
                    ln.put("committed_offset", c);
                    ln.put("end_offset", e);
                    ln.put("lag", l);
                    if (l >= 0) {
                        totalLag += l;
                        lagByTopic.merge(tp.topic(), l, Long::sum);
                    }
                }
                g.put("total_lag", totalLag);
                ObjectNode lbt = g.putObject("lag_by_topic");
                lagByTopic.forEach(lbt::put);
            }
            return out;
        }
    }
}
