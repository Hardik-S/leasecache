//! Every interleaving of a small case, against the claim in L1: once the
//! invalidation for a write has reached the cache, no older value is cached.
//!
//! There is one key. Its value is the number of writes so far, so of two
//! values the older one is the smaller.

use leasecache::cache::{Cache, Lookup, Token};

const KEY: &[u8] = b"k";
const LEASE_TIME: u64 = 10;
/// Room for the key and little else.
const CAPACITY: usize = 300;

/// Where a client is in its one read through the cache.
#[derive(Clone, Copy, Debug)]
enum Client {
    LooksUp,
    ReadsDatabase(Token),
    Fills(Token, u8),
    Done,
}

/// What goes wrong, once, at any point of the run.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mishap {
    LeaseRunsOut,
    Eviction,
    /// The cache comes back empty, and counts tokens from this number.
    Restart(Token),
}

/// A way to break the design, which the check must notice.
#[derive(Clone, Copy, PartialEq)]
enum Flaw {
    None,
    PlainSets,
    /// Reads miss the latest write.
    LaggingReads,
}

#[derive(Clone)]
struct World {
    cache: Cache,
    now: u64,
    clients: [Client; 2],
    /// The value in the database.
    written: u8,
    /// What the daemon has read from the log but not yet deleted.
    deleting: Option<u8>,
    /// The write whose invalidation the cache has had.
    invalidated: u8,
    mishap: Option<Mishap>,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Client(usize),
    Write,
    Daemon,
    Mishap,
}

impl World {
    /// Takes `step`, or returns false if there is nothing to do there.
    fn take(&mut self, step: Step, flaw: Flaw) -> bool {
        match step {
            Step::Client(i) => {
                self.clients[i] = match self.clients[i] {
                    Client::LooksUp => match self.cache.get(self.now, KEY) {
                        Lookup::Miss(token) => Client::ReadsDatabase(token),
                        Lookup::Hit(_) | Lookup::Wait(_) => Client::Done,
                    },
                    Client::ReadsDatabase(token) => {
                        let lag = u8::from(flaw == Flaw::LaggingReads);
                        Client::Fills(token, self.written.saturating_sub(lag))
                    }
                    Client::Fills(token, value) => {
                        if flaw == Flaw::PlainSets {
                            self.cache.set(0, KEY, vec![value]);
                        } else {
                            self.cache.fill(self.now, KEY, token, vec![value]);
                        }
                        Client::Done
                    }
                    Client::Done => return false,
                }
            }
            Step::Write if self.written < 2 => self.written += 1,
            Step::Daemon => match self.deleting.take() {
                Some(write) => {
                    self.cache.delete(self.now, KEY);
                    self.invalidated = write;
                }
                None if self.invalidated < self.written => self.deleting = Some(self.written),
                None => return false,
            },
            Step::Mishap => match self.mishap.take() {
                Some(Mishap::LeaseRunsOut) => self.now += LEASE_TIME,
                Some(Mishap::Eviction) => self.cache.set(0, b"big", vec![0; 180]),
                Some(Mishap::Restart(first)) => self.cache = cache(first),
                None => return false,
            },
            Step::Write => return false,
        }
        true
    }

    fn holds(&self) -> bool {
        // On a copy, as a lookup can give out a lease.
        match self.cache.clone().get(self.now, KEY) {
            Lookup::Hit(value) => value[0] >= self.invalidated,
            _ => true,
        }
    }
}

fn cache(first_token: Token) -> Cache {
    Cache::new(CAPACITY, LEASE_TIME, 0, u64::MAX, first_token)
}

/// Runs everything that can follow `world`, depth first, and counts the
/// complete runs. Stops at the first run that breaks the claim: `path` is
/// then how it went.
fn explore(world: &World, flaw: Flaw, path: &mut Vec<Step>) -> Result<u64, ()> {
    let mut runs = 0;
    for step in [
        Step::Client(0),
        Step::Client(1),
        Step::Write,
        Step::Daemon,
        Step::Mishap,
    ] {
        let mut next = world.clone();
        if !next.take(step, flaw) {
            continue;
        }
        path.push(step);
        if !next.holds() {
            return Err(());
        }
        runs += explore(&next, flaw, path)?;
        path.pop();
    }
    Ok(runs.max(1))
}

fn check(mishap: Mishap, flaw: Flaw) -> Result<u64, Vec<Step>> {
    let world = World {
        cache: cache(0),
        now: 0,
        clients: [Client::LooksUp; 2],
        written: 0,
        deleting: None,
        invalidated: 0,
        mishap: Some(mishap),
    };
    let mut path = Vec::new();
    explore(&world, flaw, &mut path).map_err(|()| path)
}

#[test]
fn no_stale_set_sticks_when_a_lease_runs_out() {
    let runs = check(Mishap::LeaseRunsOut, Flaw::None).unwrap();
    assert!(runs > 10_000, "only {runs} runs");
}

#[test]
fn no_stale_set_sticks_across_an_eviction() {
    let runs = check(Mishap::Eviction, Flaw::None).unwrap();
    assert!(runs > 10_000, "only {runs} runs");
}

#[test]
fn no_stale_set_sticks_across_a_restart() {
    let runs = check(Mishap::Restart(1000), Flaw::None).unwrap();
    assert!(runs > 10_000, "only {runs} runs");
}

/// The race that leases are for: read, write, delete, then fill.
#[test]
fn plain_sets_are_caught() {
    let path = check(Mishap::Eviction, Flaw::PlainSets).unwrap_err();
    assert!(matches!(path.last(), Some(Step::Client(_))), "{path:?}");
}

/// A client from before the restart holds token 1, and so does whoever
/// misses first after it.
#[test]
fn tokens_that_start_over_after_a_restart_are_caught() {
    check(Mishap::Restart(0), Flaw::None).unwrap_err();
}

/// A lease taken after the delete protects nothing if the read that follows
/// can miss the write (L2).
#[test]
fn a_database_with_lagging_reads_is_caught() {
    check(Mishap::Eviction, Flaw::LaggingReads).unwrap_err();
}
