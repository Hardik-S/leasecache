# leasecache

Memcache leases and log-driven invalidation, from *Scaling Memcache at Facebook* (NSDI 2013), in front of [faultline](https://github.com/Hardik-S/faultline), a Raft key-value store.

- **Leases** stop a slow client from caching a value that has since been overwritten, and stop every client that misses a hot key from hitting the database at once.
- **An invalidation daemon** follows faultline's committed log, the way mcsqueal follows MySQL's, so a client that dies before its delete leaves nothing stale behind.

**Status:** just started. The design is in [DECISIONS.md](DECISIONS.md).
