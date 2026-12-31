# Design

How leasecache works as built. [DECISIONS.md](../DECISIONS.md) has the reasons one by one, and L-numbers here point there.

```
              1 get, 4 fill                      2 miss: read
 application ───────────────► cache server       (or: write, then
   (Store)  ◄───────────────  (one lock)          delete the key)
      │        hit, lease        ▲                      │
      │        or wait           │ delete               │
      │                          │ (what a writer       │
      │                       daemon  may have missed)  │
      │                          ▲                      │
      │                          │ committed log        │
      └──────────────────────► faultline (3 nodes) ◄────┘
```

## The problem
A look-aside cache has two well-known races (L1).

**The stale set.** Client A misses, reads `1` from the database and is held up. B writes `2` and deletes the key. A sets `1`. The cache now has a value older than the write, and nothing will ever remove it.

**The herd.** A hot key is deleted. Every client that asks before it is back goes to the database.

## A read
`Store::get` asks the cache, which gives one of three answers (`cache::Lookup`):

- **Hit.** Done.
- **Miss, with a lease.** The client reads the database, then fills with the lease's token. The cache takes the fill only if that token is still the key's.
- **Wait.** Someone else has the lease. The server holds the answer back until the fill comes, for up to 100 ms at a time (L8). A caller that prefers an old value to waiting uses `get_maybe_stale` and is told that it is old (L4).

`Store::get_many` does this for many keys with one request to the cache, one to the database for those that missed, and one to fill them (L12, L13).

A cache that can't be reached makes reads slower and never fails them: they go to the database, or to a spare server if there is one (L14), and the cache is left alone for a second (L9).

## A write
Put, delete and cas go to the database first and then delete the key, whatever the database answered (L10). The delete voids the lease, even if nothing was cached.

## Why no stale value stays
Claim: once the delete for write *w* has reached the cache, no value older than *w* is cached or gets cached.

1. The delete removes what is cached and voids the lease. So a later fill is taken only if its lease was given after the delete.
2. Its client read the database after it got that lease, so after the delete, so after *w* was committed.
3. Faultline's reads are linearizable, so that read saw *w* or something newer.

Each step leans on something, and the tests take each away to see the claim fail (`tests/races.rs`):

| Taken away | What goes wrong |
|---|---|
| tokens (plain sets) | step 1: a fill from before the delete is taken |
| tokens that differ after a restart | step 1: an old token matches a new lease |
| linearizable reads | step 3: the read misses *w* |

The claim says nothing until the delete arrives. A client sees its own writes because its delete is done when `put` returns, but another client may be given the old value until then.

## When the delete doesn't come
A writer can die between its write and its delete. So the daemon follows faultline's committed log and deletes every key written (L5). It asks a node what was committed after index *i*, sends the keys to the cache, and the cache notes how far it got in the same request (L11). A new daemon goes on from there.

- **If the log was compacted past that index,** which keys were written is lost, and it flushes the cache.
- **Repeating a delete is harmless.** It costs at most a miss. So the daemon may repeat a batch after an error, and two daemons may run at once.
- **It takes about 3 ms** from the commit to the delete ([staleness.md](staleness.md)).

## Inside the cache
`cache::Cache` is a plain data structure: a map with a byte limit, and an ordered map from last use to key for eviction. It is told the time and never asks for it, which is why every interleaving can be run (L6). A slot is either a cached value, or a missing one with perhaps a lease and perhaps a stale value.

An evicted slot takes its lease along, and the fill is refused. That is safe and costs a read.

`server` puts one lock and a thread per connection around it. A waiting get holds no lock. A fill wakes everyone who waits for the key; a delete wakes one, who gets the next lease.

## What it doesn't do
- **More than one cache server.** There is no pool and no hashing of keys to servers. A fleet needs that, and with it the case of two clients that disagree on where a key lives.
- **Bound staleness while the daemon can't reach the cache.** If clients still can, old values stay until it is back. The paper has the same gap.
- **Hold back a herd while the cache is down, without a spare server.** Then those reads go to the database with nothing in between. With one, they go there (L14), and a value on it can be out of date for as long as its `--max-age-ms`. `tests/spare.rs` checks that limit over every interleaving of a small case.
