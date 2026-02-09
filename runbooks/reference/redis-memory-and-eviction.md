# Reference: Redis memory limits and eviction

Paraphrased from the Redis documentation ("Key eviction", `INFO`,
`CONFIG SET`, and "SLOWLOG"). Source: https://redis.io/docs/

## maxmemory

`maxmemory` limits the memory Redis uses for its dataset. When the limit is
reached Redis applies the configured `maxmemory-policy`. With `noeviction`,
write commands that would use more memory return an error
(`OOM command not allowed when used memory > 'maxmemory'`) while reads keep
working. Memory used by internal structures and client buffers counts
towards `used_memory`, so a limit set below that overhead makes every write
fail even when no keys remain.

## Eviction policies

`allkeys-lru` evicts the least recently used keys among all keys;
`allkeys-lfu` the least frequently used; `volatile-lru`, `volatile-lfu`,
`volatile-ttl` and `volatile-random` consider only keys with an expiry;
`allkeys-random` evicts random keys. The `evicted_keys` counter in
`INFO stats` counts keys removed because of the limit, as opposed to
`expired_keys`, which counts keys removed when their TTL ran out.

## INFO memory fields

`used_memory` is the total allocated by Redis; `used_memory_dataset` the
part used by keys and values; `used_memory_overhead` the part used by
internal structures; `maxmemory` and `maxmemory_policy` show the limit and
policy; `mem_fragmentation_ratio` compares resident memory with
`used_memory`.

## Slow log

`SLOWLOG GET` returns commands that took longer than
`slowlog-log-slower-than` microseconds to execute (excluding network time),
up to `slowlog-max-len` entries.
