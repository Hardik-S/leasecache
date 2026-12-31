# leasecache: decisions

Numbered. A decision changes only through a new entry that names the one it replaces.

## L1. Goal
A look-aside cache in front of [faultline](https://github.com/Hardik-S/faultline), built to the lease and invalidation design in *Scaling Memcache at Facebook* (Nishtala et al., NSDI 2013), sections 3.2.1 and 4.1. Two claims, each to be shown and not just stated:
- **No stale set sticks.** Once the invalidation for a write has reached the cache, no value older than that write is cached.
- **A hot key's misses don't become a herd.** While one client fetches a missing key, the others wait for it or take a value marked stale.

**Out of scope:** pools, regional replication, UDP gets, slab allocation, and being production-ready.

## L2. Look-aside, and what the store must give
- A read asks the cache, and on a miss reads the database and fills the cache. A write goes to the database, then deletes the key from the cache. The cache never writes to the database.
- **This leans on faultline's reads being linearizable.** A client that gets a lease reads the database after that, so it sees every write committed before the lease was given. With a lagging read replica that is false, and a lease would protect nothing (the paper needs remote markers for that case).
- **Any node may answer.** A faultline follower asks the leader for the index to read at (faultline D16), so its answers are linearizable too. A follower that answered from its own state would be the lagging read above.

## L3. Leases
- A miss may return a lease: a token bound to the key. Only a fill that carries the key's current token is taken.
- **Deleting the key voids its lease,** even if nothing was cached. That closes the stale set: a client reads the old value, another writes and deletes, and the first then fills with what it read.
- **One lease at a time per key.** Other clients that miss are told someone is fetching. If the holder dies, the lease can be given again after a time limit, and the old token stops working.
- **Difference from the paper:** it gives a token at most every 10 seconds per key, deletes or not. Here a delete lets the next miss have one at once. Database reads of a key are then bounded by its writes, not by the clock, and nobody waits 10 seconds after a write.
- **Tokens start at a random number.** Counting from 1 after a restart would give out tokens that clients from before the restart still hold.

## L4. Stale values
- A deleted value is kept for a short while, marked stale. A client told that someone is fetching can take it instead of waiting.
- Clients have to ask for this. By default a read waits.

## L5. Invalidation from the log
- The client deletes the key after its write, so it reads its own writes. That isn't enough: it can die in between, or its delete can get lost.
- **So a daemon also follows faultline's committed log and deletes every key written,** as mcsqueal follows MySQL's. It starts from the oldest entry and moves on only once the cache has taken the deletes.
- **If the log it needs is compacted away, it flushes the whole cache.** Anything could have changed.
- **What isn't bounded:** while the daemon can't reach the cache but clients can, stale values stay. The paper has the same gap.

## L6. Shape
- The cache is a plain data structure that is told the time and never asks for it. The TCP server is a thin shell around it, so the rules above are tested without sockets or sleeps.
- It uses faultline's framing and client crate, pinned to a commit.

## L7. Evidence
- Every interleaving of a few clients, writes and the daemon is run against the L1 claim, and the same check has to fail with plain sets instead of leases.
- A herd experiment measures database reads and stale reads for a hot key, with and without leases.

## L8. A get waits at the server, not by asking again (extends L3)
- **A get says how long it will wait.** If someone else is fetching the key, the server holds the answer back until the key is filled, and gives every waiter that value.
- **The value is new enough.** A fill is only taken if no delete came since its lease. So any write whose delete was done before the get began was also done before that lease was given, or the lease would be void, and the fetch saw it (L2).
- **A delete wakes one waiter.** It voids the lease they all wait on, so one of them has to fetch. Waking them all would only have the rest go back to waiting.
- **A lease that runs out wakes nobody.** The clients' waits are short (100 ms), and the first to ask again gets the new lease.
- **Why not poll:** with nonstop writes a value is deleted again before a poll finds it, and the polls load the machine that has to answer the fetch ([docs/herd.md](docs/herd.md)).

## L9. A cache that fails is left alone for a second (extends L2)
- **After an error, a store's reads go straight to the database for 1 s.** A cache that hangs costs a timeout (200 ms) each time it is asked, and without this every read would pay it.
- **Writes still try to delete the key every time.** Other clients may be reading from that cache. So writes stay slow while it hangs.
- **What it costs:** the database gets these reads, with no lease to hold back a herd, and one slow answer is enough to start it. A store with a spare server sends them there (L14).

## L10. Every write goes to the database, then deletes the key (extends L2)
- **Put, delete and cas share one path,** and the delete is sent whatever the database answered. After an error nobody knows whether the write took effect.
- **A cas that didn't match deletes too.** It changed nothing, but the value it expected usually came from the cache. If that was stale, a client that reads again and retries would get it again. This costs a miss when the value was fresh and another writer simply came first; that writer deletes the key anyway.
- **A cas may expect a stale value safely.** The database compares, so the worst case is a failed cas, never a lost update.

## L11. The cache keeps the daemon's place in the log (replaces L5's "starts from the oldest entry")
- **The place says which deletes this cache has had,** so it is stored there and moves in the same request as the deletes. A new daemon asks for it and goes on. One that started from the oldest entry would flush the whole cache whenever that entry was compacted away.
- **A cache that restarts loses its values and its place together.** The place is 0 until the running daemon sends its next deletes. Skipping ahead then is safe: the cache was empty, and whatever was filled since was read after its lease, so it includes every write from before the restart (L2).
- **It only goes forward.** With two daemons, the one behind repeats deletes and can't pull the place back.
- **Rejected: a file next to the daemon.** It would outlive a cache restart, need its own fsync, and tie the daemon to one machine.
- **The cost:** the place means something only for the log it came from. Put a new, empty database behind a cache and nothing is deleted until its log is that long. Restart the cache along with it.

## L12. A read of many keys fills what it owes before it waits (extends L3, L8)
- **One request asks for all keys,** and is answered at once with a hit, a lease or a wait for each. A page needs dozens of keys, and asking for them one by one costs a round trip each (section 3.1 of the paper).
- **The client first fetches and fills every key it got a lease for, and only then waits for the others.** If it waited first, whoever waits for its keys would also wait for the ones it waits for. With a delete in between that can even close a circle: B waits for x, x is deleted, A gets its lease and waits for y, which B owes. The rule is the one for locks: don't wait for one while someone may be waiting for yours.
- **The request itself never waits at the server.** The leases in its answer would run down meanwhile, with nobody knowing that they were given.
- **It still reads the database one key at a time,** as faultline's client has no read of many. So this makes hits cheap, not misses.
- **An answer that would outgrow a frame ends early,** and the client asks for the rest one by one. Leaving out a hit costs nothing, as looking it up handed out no lease.

## L13. A page's misses are one database read and one fill request (replaces the 4th point of L12)
- **The database read comes after all the leases,** so L2 holds for each key: the read sees every write whose delete came before the lease.
- **One fill request carries every key with its lease,** and each lease is judged on its own. A delete that took one back doesn't cost the others their fill.
- **The leases are held for one read,** not for as many as the page has misses. So whoever waits for the last key waits less too.
- **While the cache is down, the whole page is one database read.**
- **A page over 4 MiB is read one key at a time.** The database refuses to send more in one answer (faultline D14).

## L14. While the cache fails, a store may use a spare server (extends L9, and L1's scope)
- **It is another cache server, which only the store treats differently.** The paper's gutter (section 3.3). It gives out leases too, so one reader of a hot key goes to the database and the rest wait.
- **A write deletes from the spare only if it couldn't delete from the cache.** While the cache works, a write costs no extra round trip. The other way, deleting from both every time, would make every write pay for a server that is almost never read.
- **Stores can disagree about whether the cache is down.** One that reaches it doesn't delete from the spare, so one that doesn't may read the old value there. `--max-age-ms` on the spare limits for how long. The daemon doesn't know the spare either, so the same limit covers a writer that dies before its delete.
- **The age counts from the lease, not the fill.** The holder read the value after it got the lease, so no value is handed out that was overwritten longer ago than the max age. A fill that comes later than that is refused, since those who wait would get it.
- **A stale value (L4) keeps the same limit.** The delete that makes it stale can come long after the write that overwrote it, from a store that disagreed.
- **The spare takes the load, not the cache's place for good.** Each store tries the cache again every second, and goes back to it when it answers.
