# The hot-key experiment

One key, many readers in a loop, and one writer that keeps overwriting it (L7). How many reads reach the database, and does anyone get a stale value without being told?

```
cargo run --release --bin herd -- --readers 64 --pause-ms 50 --secs 2 --rounds 3
```

`herd` starts a 3-node faultline cluster (real sockets, real fsync) and a cache server in its own process, and reads three ways:

- **Plain sets:** a miss reads the database and sets the value, as with memcached before leases.
- **Leases:** `Store::get`. One reader fetches, the others wait for it.
- **Stale allowed:** `Store::get_maybe_stale`. One reader fetches, the others take the value from before the last write, marked as such.

A value is a version number. The writer announces a version once its write and its delete are both done. A read that began after that and returns an older version counts as **stale** if it wasn't marked. The daemon isn't running, as no writer dies here.

**Machine:** Intel Core i7-1355U (10 cores, 12 threads), Windows 11. Database, cache and readers share it, so compare the rows of a table with each other and not with other machines.

## A write every 50 ms

64 readers, 5 ms between a reader's reads. The median of three 2 s runs, the three ways taking turns.

| | Reads/s | Database reads per write | Stale reads | Marked stale | p50 | p99 |
|---|---|---|---|---|---|---|
| Plain sets | 10,156 | 25.2 | 0 | | 0.35 ms | 8.5 ms |
| Leases | 9,176 | **1.0** | 0 | | 0.43 ms | 18.6 ms |
| Stale allowed | 10,596 | **1.0** | 0 | 13% | 0.37 ms | 1.6 ms |

Each delete sends 25 of the 64 readers to the database with plain sets, and one with leases.

## Nonstop writes

The same, with no pause between writes.

| | Reads/s | Database reads per write | Stale reads | Marked stale | p50 | p99 |
|---|---|---|---|---|---|---|
| Plain sets | 7,498 | 14.5 | **2.4–5.6%** | | 0.60 ms | 22.9 ms |
| Leases | 1,103 | 1.0 | 0 | | 35.0 ms | 237.6 ms |
| Stale allowed | 9,726 | 1.0 | 0 | 92% | 0.34 ms | 4.2 ms |

This is where plain sets go wrong: a reader fetches a value, a write and its delete go through, and the reader then sets what it fetched. Every read until the next delete gets the old value and has no way to know.

**Leases do badly here.** A reader that waits asks again every 2 ms, and by then the value is often filled and deleted again. That is [#13](https://github.com/Hardik-S/leasecache/issues/13).

## Why the readers pause

The first version had each reader read again at once. Once they all hit, a few dozen of them took every core, the database's nodes got no time for their heartbeats, and writes timed out for lack of a leader. That measured the laptop and not the cache.
