# Kafka consumer group rebalancing storm

The consumer group keeps rebalancing, so members spend their time joining
and syncing instead of consuming.

## Symptoms

- Consumer lag grows in bursts and partitions show no owner for seconds at
  a time.
- Group state flips between `PreparingRebalance`, `CompletingRebalance` and
  `Stable`; the generation number climbs quickly.
- Consumer logs show repeated `JoinGroup` / `SyncGroup`, `REBALANCE_IN_PROGRESS`,
  or `COORDINATOR_NOT_AVAILABLE` errors.
- Broker logs show `Preparing to rebalance group` many times a minute.

## How to confirm

- `kafka-consumer-groups.sh --describe --group consumer --state` repeatedly:
  state and generation keep changing.
- Member count changes between reads, or stays at one while the generation
  still climbs (coordinator problem rather than members coming and going).
- Rule out a plain slow consumer: with a slow consumer the group stays
  `Stable` and lag grows smoothly.

## Likely causes

- Processing a poll takes longer than `max.poll.interval.ms`, so the member
  is evicted and rejoins.
- Session timeouts from GC pauses or network blips.
- Instances restarting in a loop (crash loop, failing health check).
- A broker-side coordinator fault: after a clock jump Kafka 4.1.0's group
  coordinator has been seen to fail every write and loop on
  `COORDINATOR_NOT_AVAILABLE`; restarting the broker clears it.

## Fixes

- Shorten per-poll work or raise `max.poll.interval.ms`.
- Use static membership (`group.instance.id`) for planned restarts.
- Fix the crash loop or health check.
- For the coordinator fault, restart the broker.
- Expected impact: lag drains once the group stays `Stable`.
