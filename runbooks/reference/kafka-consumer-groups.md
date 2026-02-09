# Reference: Kafka consumer groups, offsets and lag

Paraphrased from the Apache Kafka 4.0 documentation (consumer
configuration, "Consumer Groups", the group coordinator and the
`kafka-consumer-groups` tool). Source: https://kafka.apache.org/documentation/

## Committed offsets and lag

A consumer group stores, per partition, the offset of the next record it
will process (the committed offset). Lag for a partition is the log end
offset minus the committed offset. A consumer that commits after each batch
shows lag that rises and falls by about one batch; lag that rises
continuously means the group is processing slower than producers write.

## Group membership and rebalancing

Consumers in a group share the partitions of the topics they subscribe to;
each partition is assigned to one member. The group coordinator, a broker,
manages membership. A rebalance reassigns partitions when members join or
leave, when a member misses heartbeats for longer than `session.timeout.ms`,
or when it does not call poll within `max.poll.interval.ms`. During a
rebalance the affected partitions are not consumed. Static membership
(`group.instance.id`) lets a member restart without triggering a rebalance.

## Group states

A group is `Empty`, `PreparingRebalance`, `CompletingRebalance`, `Stable`
or `Dead`. A healthy group stays `Stable`; frequent changes of state and a
fast-growing generation number indicate repeated rebalances.

## Retention

Records are kept according to `retention.ms` and `retention.bytes`. Records
older than retention are deleted regardless of whether a group has consumed
them.
