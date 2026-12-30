# The hot-key experiment

One key, many readers in a loop, and one writer that keeps overwriting it (L7). How many reads reach the database, and does anyone get a stale value without being told?

```
cargo run --release --bin herd -- --readers 64 --pause-ms 50 --secs 2 --rounds 3
```

`herd` starts a 3-node faultline cluster (real sockets, real fsync) and a cache server in its own process, and reads three ways:

- **Plain sets:** a miss reads the database and sets the value, as with memcached before leases.
- **Leases:** `Store::get`. One reader fetches, and the cache answers the others when the value arrives (L8).
- **Stale allowed:** `Store::get_maybe_stale`. One reader fetches, the others take the value from before the last write, marked as such.

A value is a version number. The writer announces a version once its write and its delete are both done. A read that began after that and returns an older version counts as **stale** if it wasn't marked. The daemon isn't running, as no writer dies here.

**Machine:** Intel Core i7-1355U (10 cores, 12 threads), Windows 11. Database, cache and readers share it, so compare the rows of a table with each other and not with other machines.

## A write every 50 ms

64 readers, 5 ms between a reader's reads. The median of three 2 s runs, the three ways taking turns.

| | Reads/s | Database reads per write | Stale reads | Marked stale | p50 | p99 |
|---|---|---|---|---|---|---|
| Plain sets | 10,602 | 21.5 | 0 | | 0.36 ms | 6.5 ms |
| Leases | 9,678 | **1.0** | 0 | | 0.46 ms | 10.2 ms |
| Stale allowed | 10,690 | **1.0** | 0 | 11% | 0.35 ms | 1.9 ms |

Each delete sends about 20 of the 64 readers to the database with plain sets, and one with leases.

## Nonstop writes

The same, with no pause between writes.

| | Reads/s | Database reads per write | Stale reads | Marked stale | p50 | p99 |
|---|---|---|---|---|---|---|
| Plain sets | 7,480 | 14.5 | **1.0–8.4%** | | 0.44 ms | 19.8 ms |
| Leases | 3,956 | 1.0 | 0 | | 7.5 ms | 60.3 ms |
| Stale allowed | 9,818 | 1.0 | 0 | 90% | 0.36 ms | 4.8 ms |

This is where plain sets go wrong: a reader fetches a value, a write and its delete go through, and the reader then sets what it fetched. Every read until the next delete gets the old value and has no way to know.

**Leases are the slowest way here**, at about half the reads of plain sets. The value is gone most of the time, so most reads wait for a database read. That is the price of never returning an old value; a reader that can take a marked one doesn't pay it.

**A second series**, on the same machine when it was slower, had the same order. Plain sets went to the database 24–44 times per write with a pause and 17–23 without one. None of its plain reads were stale: whether a set loses the race is down to timing, so a run without stale reads doesn't show that plain sets are safe.

## With the cache down

The same 64 readers with a write every 50 ms, but nothing answers at the cache's address. **Without a spare**, each reader goes to the database. **With a spare** (L14), it goes to another cache server, whose values live for 1 s at most. The median of three 2 s runs.

| | Reads/s | Database reads/s | Database reads per write | Stale reads | p50 | p99 |
|---|---|---|---|---|---|---|
| Without a spare | 7,126 | 7,126 | 1,782 | 0 | 1.85 ms | 15.6 ms |
| With a spare | 8,822 | **4.5** | **1.1** | 0 | 0.44 ms | 5.1 ms |

There are only 8 writes in a run, not 36: each one waits for the 200 ms timeout of a delete the cache doesn't answer (L9). So compare the database reads per second first.

No read was stale because all these stores agree that the cache is down. When they don't, the ones on the spare can be up to its max age behind.

## Waiting at the server, before and after

A reader without the lease first asked again every 2 ms ([#13](https://github.com/Hardik-S/leasecache/issues/13)). By then the value had often been filled and deleted again. Now the cache holds the request and answers it when the value is filled. The old and the new program took turns, three rounds each, in the second series:

| Leases | Reads/s | p50 | p99 |
|---|---|---|---|
| Nonstop writes, polling | 958–1,974 | 13.4–20.2 ms | 331–671 ms |
| Nonstop writes, waiting | 2,685–4,148 | 6.4–12.0 ms | 77–120 ms |
| A write every 50 ms, polling | 32–622 | 0.4 ms–4.6 s | 1.6–4.7 s |
| A write every 50 ms, waiting | 7,644–8,760 | 0.7–0.9 ms | 8–17 ms |

The third row isn't what polling always does. In an earlier series it got 9,176 reads/s. In this one it stalled in every round, and in two of the three the program then stopped with a timeout. We don't know why; polls taking the processor from the database's nodes would explain it, but that wasn't checked. Waiting didn't stall in any round.

## Why the readers pause

The first version had each reader read again at once. Once they all hit, a few dozen of them took every core, the database's nodes got no time for their heartbeats, and writes timed out for lack of a leader. That measured the laptop and not the cache.
