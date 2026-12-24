# leasecache

Memcache leases and log-driven invalidation, from *Scaling Memcache at Facebook* (NSDI 2013), in front of [faultline](https://github.com/Hardik-S/faultline), a Raft key-value store.

- **Leases** stop a slow client from caching a value that has since been overwritten, and stop every client that misses a hot key from hitting the database at once.
- **An invalidation daemon** follows faultline's committed log, the way mcsqueal follows MySQL's, so a client that dies before its delete leaves nothing stale behind.

**Status:** the cache, its TCP server, the client and the daemon work as a library, tested against a 3-node cluster on loopback. Still to come: binaries to run them, and the hot-key experiment. The design is in [DECISIONS.md](DECISIONS.md).

## What is checked
- `tests/races.rs` runs every interleaving of two clients, two writes and the daemon, with a lease that expires, an eviction or a cache restart at any point: about 200,000 runs for each. No value older than a write may stay cached once that write's delete has arrived. Plain sets, tokens that start over after a restart, and lagging database reads each have to break this, or the check is worth nothing.
- `tests/cluster.rs` runs the client and the daemon with a real cluster: a writer that dies before its delete, a lease holder that dies, a cache that is down, and a log that was compacted away.
