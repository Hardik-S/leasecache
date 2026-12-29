# Reading a page of keys

A page needs 24 keys (the average in the paper, section 3.1). What does it cost to ask for them one at a time with `Store::get`, and all at once with `Store::get_many` (L12)?

```
cargo run --release --bin pages -- --keys 24 --clients 8 --rounds 5
```

`pages` starts a 3-node faultline cluster and a cache in its own process. Each client reads the same page in a loop. **Nothing cached** means that each client empties the cache before each page. Values are 100 bytes. The ways take turns, 1 s each. Medians of five rounds, on a Core i7-1355U laptop that everything shares:

| | Clients | One at a time, p50 | At once, p50 | One at a time, p99 | At once, p99 |
|---|---|---|---|---|---|
| All cached | 1 | 5.69 ms | **0.31 ms** | 10.4 ms | 0.7 ms |
| All cached | 8 | 3.53 ms | **0.33 ms** | 6.7 ms | 0.9 ms |
| Nothing cached | 1 | 29.7 ms | 22.4 ms | 39.5 ms | 32.7 ms |
| Nothing cached | 8 | 23.6 ms | 24.3 ms | 37.9 ms | **51.4 ms** |

**Hits are 11 to 18 times cheaper.** The time was the round trips.

**Misses aren't.** The database is still read one key at a time, about 1 ms each, and that is most of the page. A read of many keys in faultline would be the next step.

**With several clients that miss at once, the slowest pages get slower.** One request takes the leases of all the keys that nobody has yet. So one client fetches the whole page while the others wait for it. Asking one at a time, the clients spread out over the keys and fetch some for each other.
