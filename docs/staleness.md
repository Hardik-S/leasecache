# How long a dead writer's stale value stays

A writer that dies between its database write and its delete leaves the old value in the cache until the daemon removes it (L5). This measures for how long, from the moment the database answered the write.

```
cargo run --release --bin staleness
```

A 3-node cluster, a cache and a daemon run in one process on loopback, with real fsyncs. For each write, the old value is put in the cache, the database is written without a delete, and the cache is asked over and over until the value is gone. 300 writes, one after another and with no other load, while the daemon follows each node in turn:

| Daemon follows | p50 | p99 | max |
|---|---|---|---|
| node 0 | 2.9 ms | 4.8 ms | 7.2 ms |
| node 1 | 3.0 ms | 6.0 ms | 7.1 ms |
| node 2 | 2.9 ms | 4.3 ms | 4.6 ms |

A second run gave 2.9, 3.1 and 2.9 ms (p50), and no value stayed longer than 6.5 ms. Most of it is the daemon's own pause of up to 5 ms when the log has nothing new. It makes no difference which node the daemon follows.

**It used to.** The leader knows an entry is committed once a majority has it, and faultline's leader used to tell the followers only in its next message. With no other load that was the next heartbeat, 50 ms after the last one:

| Daemon followed | p50 | p99 | max |
|---|---|---|---|
| node 0, a follower | 54.2 ms | 63.6 ms | 99.5 ms |
| node 1, a follower | 56.8 ms | 63.4 ms | 67.3 ms |
| node 2, the leader | 2.9 ms | 6.3 ms | 20.8 ms |

Following only the leader would have hidden that, at the price of more load on the busiest node. Instead the leader now tells its followers of a commit at once ([faultline#56](https://github.com/Hardik-S/faultline/issues/56)), which helps whoever reads the log from a follower.

Measured on a laptop: Intel Core i7-1355U, NVMe SSD, Windows 11.
