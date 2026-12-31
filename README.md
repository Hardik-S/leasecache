# leasecache

Memcache leases and log-driven invalidation, from *Scaling Memcache at Facebook* (NSDI 2013), in front of [faultline](https://github.com/Hardik-S/faultline), a Raft key-value store.

- **Leases** stop a slow client from caching a value that has since been overwritten, and stop every client that misses a hot key from hitting the database at once.
- **An invalidation daemon** follows faultline's committed log, the way mcsqueal follows MySQL's, so what a client that dies before its delete leaves behind is gone after about 3 ms ([docs/staleness.md](docs/staleness.md)).

> 64 clients read one key while another overwrites it every 50 ms. After each write, about 20 of them go to the database with plain sets, and 1 with leases. With nonstop writes, up to 8% of a run's reads with plain sets are stale and don't know it, and none are with leases. See [docs/herd.md](docs/herd.md), including where leases are slower.

**Status:** the cache, its TCP server, the client and the daemon work, tested against a 3-node cluster on loopback. How it works is in [docs/design.md](docs/design.md), and the reasons for it in [DECISIONS.md](DECISIONS.md).

## What is checked
- `tests/races.rs` runs every interleaving of two clients, two writes and the daemon, with a lease that expires, an eviction or a cache restart at any point: about 200,000 runs for each. No value older than a write may stay cached once that write's delete has arrived. Plain sets, tokens that start over after a restart, and lagging database reads each have to break this, or the check is worth nothing.
- `tests/spare.rs` does the same for a server with a max age (L14), where a write may never be deleted: two clients, a write, a late delete and the clock. Nothing may be handed out, stale values included, once it was overwritten a max age ago. This found a bug: a delete used to give a value more time (#35).
- `tests/cluster.rs` runs the client and the daemon with a real cluster: a writer that dies before its delete, a cas that expected a stale value, a lease holder that dies, a cache that is down, a daemon that is replaced, and a log that was compacted away.
- `tests/herd.rs` is a short run of the hot-key experiment: with leases, at most one database read for each value, and nothing stale that isn't marked.
- `tests/binary.rs` runs the `leasecache` binary as processes, including a daemon that starts before its cache does.

## Run it
In a faultline checkout, build the database and start three nodes:

```
cargo build --release -p fl-server
DB=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
for id in 0 1 2; do ./target/release/fl-server --id $id --peers $DB --dir data/$id & done
```

Here, start the cache and the daemon:

```
cargo build --release
./target/release/leasecache serve --listen 127.0.0.1:7100 --capacity-mb 64 &
./target/release/leasecache follow --db $DB --cache 127.0.0.1:7100 &
```

`leasecache stats --cache 127.0.0.1:7100` prints its hits, misses, waits and so on.

An application goes through `leasecache::store::Store`, which reads from the cache first and deletes from it on every put, delete and cas. `Store::get_many` reads a page of keys at once: 24 keys take 0.3 ms instead of 3.5 or more if they are cached, and 1.4 ms instead of 27 if none is ([docs/pages.md](docs/pages.md)). `Store::with_spare` names a second cache server to read from while the first can't be reached (L14); start that one with `--max-age-ms 1000`. The daemon covers for an application that dies in between. It can be restarted at any time and goes on where it stopped. If the database is replaced by an empty one, restart the cache too (L11).
