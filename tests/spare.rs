//! Every interleaving of a small case on a spare server, against the claim in
//! L14: it hands out no value that was overwritten a max age ago or longer.
//!
//! There is one key and one write. Its writer reached the cache, so it
//! doesn't delete from the spare. Another writer that didn't may still do so
//! at any time.

use leasecache::cache::{Cache, Lookup, Token};

const KEY: &[u8] = b"k";
const MAX_AGE: u64 = 2;
const LEASE_TIME: u64 = 1;
const STALE_TIME: u64 = 2;
const OLD: u8 = 0;
const NEW: u8 = 1;

/// Where a client is in its one read through the spare.
#[derive(Clone, Copy, Debug)]
enum Client {
    LooksUp,
    ReadsDatabase(Token),
    Fills(Token, u8),
    Done,
}

#[derive(Clone)]
struct World {
    spare: Cache,
    now: u64,
    ticks_left: u32,
    clients: [Client; 2],
    /// When the old value was overwritten.
    written: Option<u64>,
    deleted: bool,
    /// A way to break the design: a value's age counts from its fill.
    age_from_fill: bool,
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Client(usize),
    Write,
    Delete,
    Tick,
}

impl World {
    /// Takes `step`, or returns false if there is nothing to do there.
    fn take(&mut self, step: Step) -> bool {
        match step {
            Step::Client(i) => {
                self.clients[i] = match self.clients[i] {
                    Client::LooksUp => match self.spare.get(self.now, KEY) {
                        Lookup::Miss(token) => Client::ReadsDatabase(token),
                        Lookup::Hit(_) | Lookup::Wait(_) => Client::Done,
                    },
                    Client::ReadsDatabase(token) => {
                        let value = if self.written.is_some() { NEW } else { OLD };
                        Client::Fills(token, value)
                    }
                    Client::Fills(token, value) => {
                        if self.age_from_fill {
                            self.spare.set(self.now, KEY, vec![value]);
                        } else {
                            self.spare.fill(self.now, KEY, token, vec![value]);
                        }
                        Client::Done
                    }
                    Client::Done => return false,
                }
            }
            Step::Write if self.written.is_none() => self.written = Some(self.now),
            Step::Delete if !self.deleted => {
                self.spare.delete(self.now, KEY);
                self.deleted = true;
            }
            Step::Tick if self.ticks_left > 0 => {
                self.ticks_left -= 1;
                self.now += 1;
            }
            _ => return false,
        }
        true
    }

    fn holds(&self) -> bool {
        let Some(written) = self.written else {
            return true;
        };
        // On a copy, as a lookup can give out a lease. Whoever asks after
        // that is offered the stale value, if there is one.
        let mut spare = self.spare.clone();
        let mut found = spare.get(self.now, KEY);
        if let Lookup::Miss(_) = found {
            found = spare.get(self.now, KEY);
        }
        match found {
            Lookup::Hit(value) | Lookup::Wait(Some(value)) => {
                value[0] == NEW || self.now < written + MAX_AGE
            }
            _ => true,
        }
    }
}

/// Runs everything that can follow `world`, depth first, and counts the
/// complete runs. Stops at the first run that breaks the claim: `path` is
/// then how it went.
fn explore(world: &World, path: &mut Vec<Step>) -> Result<u64, ()> {
    let mut runs = 0;
    for step in [
        Step::Client(0),
        Step::Client(1),
        Step::Write,
        Step::Delete,
        Step::Tick,
    ] {
        let mut next = world.clone();
        if !next.take(step) {
            continue;
        }
        path.push(step);
        if !next.holds() {
            return Err(());
        }
        runs += explore(&next, path)?;
        path.pop();
    }
    Ok(runs.max(1))
}

fn check(age_from_fill: bool) -> Result<u64, Vec<Step>> {
    let world = World {
        spare: Cache::new(1000, LEASE_TIME, STALE_TIME, MAX_AGE, 0),
        now: 0,
        ticks_left: 4,
        clients: [Client::LooksUp; 2],
        written: None,
        deleted: false,
        age_from_fill,
    };
    let mut path = Vec::new();
    explore(&world, &mut path).map_err(|()| path)
}

#[test]
fn no_value_is_older_than_the_max_age() {
    let runs = check(false).unwrap();
    assert!(runs > 10_000, "only {runs} runs");
}

/// The client reads, the write goes through, and the fill comes late.
#[test]
fn an_age_that_counts_from_the_fill_is_caught() {
    check(true).unwrap_err();
}
