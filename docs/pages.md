# Reading a page of keys

A page needs 24 keys (the average in the paper, section 3.1). What does it cost to ask for them one at a time with `Store::get`, and all at once with `Store::get_many` (L12)?

```
cargo run --release --bin pages -- --keys 24 --clients 8 --rounds 5
```

`pages` starts a 3-node faultline cluster and a cache in its own process. Each client reads the same page in a loop. **Nothing cached** means that each client empties the cache before each page. **Cache down** means that nobody answers at its address, which the client already knows (L9). Values are 100 bytes. The ways take turns, 1 s each. Medians of three rounds, on a Core i7-1355U laptop that everything shares:

| | Clients | One at a time, p50 | At once, p50 | One at a time, p99 | At once, p99 |
|---|---|---|---|---|---|
| All cached | 1 | 5.18 ms | **0.29 ms** | 7.5 ms | 0.7 ms |
| All cached | 8 | 3.46 ms | **0.31 ms** | 5.1 ms | 0.9 ms |
| Nothing cached | 1 | 27.3 ms | **1.36 ms** | 38.3 ms | 2.2 ms |
| Nothing cached | 8 | 30.9 ms | **3.77 ms** | 37.0 ms | 20.5 ms |
| Cache down | 1 | 14.7 ms | **0.63 ms** | 18.8 ms | 1.2 ms |
| Cache down | 8 | 25.2 ms | **1.33 ms** | 32.6 ms | 2.0 ms |

**The time was the round trips,** to the cache and to the database alike. A page of misses is now three of them: ask the cache, read the database, fill (L13).

Until faultline could read many keys at once, only the first of the three was shared. With nothing cached, a page at once took 22.4 ms with one client and 24.3 ms with 8, no better than one key at a time.

**With 8 clients that empty the cache, the slowest pages still take 20 ms.** Probably a client that waits for another's fill loses it to the next flush and has to start over. Only this benchmark flushes that often.
