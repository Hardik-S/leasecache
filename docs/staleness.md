# How long a dead writer's stale value stays

A writer that dies between its database write and its delete leaves the old value in the cache until the daemon removes it (L5). This measures for how long, from the moment the database answered the write.

```
cargo run --release --bin staleness
```

A 3-node cluster, a cache and a daemon run in one process on loopback, with real fsyncs. For each write, the old value is put in the cache, the database is written without a delete, and the cache is asked over and over until the value is gone. 300 writes, one after another and with no other load, while the daemon follows each node in turn:

| Daemon follows | p50 | p99 | max |
|---|---|---|---|
| node 0, a follower | 54.2 ms | 63.6 ms | 99.5 ms |
| node 1, a follower | 56.8 ms | 63.4 ms | 67.3 ms |
| node 2, the leader | 2.9 ms | 6.3 ms | 20.8 ms |

In a second run node 1 led, and it was again the fast one (2.8 ms, against 55.8 and 56.9 ms).

**Why a follower is slower.** The leader knows an entry is committed once a majority has it, but tells the followers only in its next message. Here that is the next heartbeat, 50 ms after the last one. Then comes the daemon's own pause of up to 5 ms.

**What follows from it.** The daemon asks whichever node it reached first, so expect about 60 ms, not 5. Other writes should shorten it, as each carries the commit index along, but that isn't measured here. Following the leader would bring it down to a few ms at the price of more load on the busiest node.

Measured on a laptop: Intel Core i7-1355U, NVMe SSD, Windows 11.
