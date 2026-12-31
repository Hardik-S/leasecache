//! The cache itself (L6): a map with a byte limit that evicts the least
//! recently used key first, and gives out leases on misses (L3).

use std::collections::{BTreeMap, HashMap};

/// What a key costs besides its own bytes and its value's: roughly the two
/// map entries. Without it, a million empty values would count as nothing.
const OVERHEAD: usize = 100;

/// Nanoseconds on any clock that never goes back.
pub type Nanos = u64;

/// The right to fill one key, once.
pub type Token = u64;

#[derive(Debug, PartialEq, Eq)]
pub enum Lookup {
    Hit(Vec<u8>),
    /// Not cached. Read the database, then `fill` with this token.
    Miss(Token),
    /// Not cached, and another client holds the lease. Ask again shortly, or
    /// make do with the value that was deleted a moment ago, if it is here.
    Wait(Option<Vec<u8>>),
}

/// What the cache has done since it started.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    pub hits: u64,
    /// Leases given: each is a client sent to the database.
    pub misses: u64,
    /// Clients told to wait, with nothing stale to offer them.
    pub waits: u64,
    /// Clients told to wait, and offered a stale value.
    pub stale: u64,
    pub fills: u64,
    /// Fills whose lease was no longer the key's.
    pub refused: u64,
    pub evictions: u64,
}

#[derive(Clone)]
enum State {
    /// The value, and when to stop handing it out.
    Cached(Vec<u8>, Nanos),
    Missing {
        /// The deleted value, and when to stop handing it out.
        stale: Option<(Vec<u8>, Nanos)>,
        /// Whoever holds this token may fill the key. Beside it is when it
        /// was given: `lease_time` later, the next miss gets a new one.
        lease: Option<(Token, Nanos)>,
    },
}

#[derive(Clone)]
struct Slot {
    state: State,
    /// When it was last used, as a key into `order`.
    used: u64,
}

#[derive(Clone)]
pub struct Cache {
    slots: HashMap<Vec<u8>, Slot>,
    /// Every key, by when it was last used.
    order: BTreeMap<u64, Vec<u8>>,
    /// Counts uses. It has nothing to do with time.
    uses: u64,
    bytes: usize,
    capacity: usize,
    lease_time: Nanos,
    stale_time: Nanos,
    max_age: Nanos,
    last_token: Token,
    /// See `follow`.
    followed: u64,
    stats: Stats,
}

fn cost(key: &[u8], state: &State) -> usize {
    let value = match state {
        State::Cached(value, _) => value.len(),
        State::Missing { stale, .. } => stale.as_ref().map_or(0, |(value, _)| value.len()),
    };
    // The key is held twice, in `slots` and in `order`.
    OVERHEAD + 2 * key.len() + value
}

impl Cache {
    /// A cache that holds at most `capacity` bytes. If the client that got a
    /// key's lease hasn't filled it within `lease_time`, another gets one.
    /// A deleted value can be had, as stale, for `stale_time`. No value is
    /// handed out after `max_age`, stale or not, counted from before it was
    /// read (L14). Tokens count up from `first_token`, which a server picks
    /// at random: after a restart, no token from before may be given out
    /// again (L3).
    pub fn new(
        capacity: usize,
        lease_time: Nanos,
        stale_time: Nanos,
        max_age: Nanos,
        first_token: Token,
    ) -> Cache {
        Cache {
            slots: HashMap::new(),
            order: BTreeMap::new(),
            uses: 0,
            bytes: 0,
            capacity,
            // Past the max age its fill would be refused.
            lease_time: lease_time.min(max_age),
            stale_time,
            max_age,
            last_token: first_token,
            followed: 0,
            stats: Stats::default(),
        }
    }

    pub fn stats(&self) -> Stats {
        self.stats
    }

    pub fn get(&mut self, now: Nanos, key: &[u8]) -> Lookup {
        if let Some(value) = self.touch(now, key) {
            self.stats.hits += 1;
            return Lookup::Hit(value);
        }
        let stale = match self.state(key) {
            Some(State::Missing { stale, lease }) => {
                let stale = stale.clone().filter(|(_, until)| now < *until);
                if lease.is_some_and(|(_, given)| now < given.saturating_add(self.lease_time)) {
                    match stale {
                        Some(_) => self.stats.stale += 1,
                        None => self.stats.waits += 1,
                    }
                    return Lookup::Wait(stale.map(|(value, _)| value));
                }
                stale
            }
            _ => None,
        };
        self.stats.misses += 1;
        self.last_token = self.last_token.wrapping_add(1);
        let lease = Some((self.last_token, now));
        self.put(key, State::Missing { stale, lease });
        Lookup::Miss(self.last_token)
    }

    fn state(&self, key: &[u8]) -> Option<&State> {
        self.slots.get(key).map(|slot| &slot.state)
    }

    /// The value, if it is cached and not too old, which makes the key the
    /// last to go.
    fn touch(&mut self, now: Nanos, key: &[u8]) -> Option<Vec<u8>> {
        let slot = self.slots.get_mut(key)?;
        let State::Cached(value, until) = &slot.state else {
            return None;
        };
        if now >= *until {
            return None;
        }
        let key = self.order.remove(&slot.used).expect("every slot is in it");
        self.uses += 1;
        slot.used = self.uses;
        self.order.insert(slot.used, key);
        Some(value.clone())
    }

    /// Caches what the holder of `token` read, unless the token is no longer
    /// the key's: a delete since then means that the value may be old. So
    /// does a lease from longer ago than the max age.
    /// Returns whether it was taken.
    pub fn fill(&mut self, now: Nanos, key: &[u8], token: Token, value: Vec<u8>) -> bool {
        let given = match self.state(key) {
            Some(State::Missing { lease, .. }) => lease.filter(|(t, _)| *t == token),
            _ => None,
        };
        let given = given.filter(|(_, at)| now < at.saturating_add(self.max_age));
        if let Some((_, given)) = given {
            self.stats.fills += 1;
            // The holder read it after it got the lease.
            self.set(given, key, value);
        } else {
            self.stats.refused += 1;
        }
        given.is_some()
    }

    /// Caches `value` whatever happened before, as memcached's plain set
    /// does, so it can cache one that is already out of date. It is here to
    /// compare leases with.
    pub fn set(&mut self, now: Nanos, key: &[u8], value: Vec<u8>) {
        self.put(key, State::Cached(value, now.saturating_add(self.max_age)));
    }

    /// The key was written: voids its lease, and keeps its value only as
    /// stale. A value that was stale already doesn't get longer.
    pub fn delete(&mut self, now: Nanos, key: &[u8]) {
        let Some(slot) = self.slots.get_mut(key) else {
            return;
        };
        let stale = match &mut slot.state {
            State::Cached(value, until) => {
                // Never past its max age: it may have been overwritten long
                // before this delete (L14).
                let until = now.saturating_add(self.stale_time).min(*until);
                Some((std::mem::take(value), until))
            }
            State::Missing { stale, .. } => stale.take(),
        };
        // The same bytes under another name, so the count stays right.
        slot.state = State::Missing { stale, lease: None };
    }

    /// Notes that the delete of every key written up to this index of the
    /// database's log has arrived. It never goes back: with two daemons, the
    /// one behind repeats what the other has done.
    pub fn follow(&mut self, upto: u64) {
        self.followed = self.followed.max(upto);
    }

    /// Where a daemon has to go on from. 0, the start, for a new cache.
    pub fn followed(&self) -> u64 {
        self.followed
    }

    /// Forgets everything, leases and stale values too. For when writes may
    /// have been missed, and any value could be old.
    pub fn flush(&mut self) {
        self.slots.clear();
        self.order.clear();
        self.bytes = 0;
    }

    fn remove(&mut self, key: &[u8]) {
        if let Some(slot) = self.slots.remove(key) {
            self.order.remove(&slot.used);
            self.bytes -= cost(key, &slot.state);
        }
    }

    /// Replaces the key's state, evicting other keys to make room. What is
    /// too big for the whole cache isn't kept, and nor is what it replaces.
    fn put(&mut self, key: &[u8], state: State) {
        self.remove(key);
        let cost = cost(key, &state);
        if cost > self.capacity {
            return;
        }
        while self.bytes + cost > self.capacity {
            let (_, oldest) = self.order.first_key_value().expect("bytes > 0");
            let oldest = oldest.clone();
            self.remove(&oldest);
            self.stats.evictions += 1;
        }
        self.uses += 1;
        self.bytes += cost;
        self.order.insert(self.uses, key.to_vec());
        let used = self.uses;
        self.slots.insert(key.to_vec(), Slot { state, used });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Nanos = 10;
    const STALE: Nanos = 5;

    fn cache(capacity: usize) -> Cache {
        Cache::new(capacity, LEASE, STALE, Nanos::MAX, 0)
    }

    fn miss(c: &mut Cache, key: &[u8]) -> Token {
        match c.get(0, key) {
            Lookup::Miss(token) => token,
            other => panic!("{other:?}"),
        }
    }

    fn hit(value: &[u8]) -> Lookup {
        Lookup::Hit(value.to_vec())
    }

    /// Room for three keys: the fourth evicts the one that went unused
    /// longest, which is not the one that was set first.
    #[test]
    fn the_least_recently_used_key_goes_first() {
        let mut c = cache(3 * cost(b"a", &State::Cached(b"1".to_vec(), 0)));
        for key in [b"a", b"b", b"c"] {
            c.set(0, key, b"1".to_vec());
        }
        assert_eq!(c.get(0, b"a"), hit(b"1"));
        c.set(0, b"d", b"1".to_vec());
        for key in [b"a", b"c", b"d"] {
            assert_eq!(c.get(0, key), hit(b"1"));
        }
        miss(&mut c, b"b");
    }

    /// Whatever is set, leased, filled and deleted, the byte count is what
    /// is held, and within the limit.
    #[test]
    fn bytes_are_counted_and_bounded() {
        let mut c = cache(1000);
        for i in 0..500usize {
            let key = [(i * 7 % 13) as u8];
            let value = vec![0; i * 31 % 400];
            match i % 5 {
                0 => c.delete(i as Nanos, &key),
                1 | 2 => c.set(0, &key, value),
                _ => {
                    if let Lookup::Miss(token) = c.get(i as Nanos, &key) {
                        c.fill(0, &key, token, value);
                    }
                }
            }
            let held: usize = c.slots.iter().map(|(k, s)| cost(k, &s.state)).sum();
            assert_eq!(c.bytes, held);
            assert!(held <= 1000);
            assert_eq!(c.order.len(), c.slots.len());
        }
        assert!(!c.slots.is_empty());
    }

    #[test]
    fn a_value_too_big_to_keep_still_replaces_the_old_one() {
        let mut c = cache(500);
        c.set(0, b"k", b"old".to_vec());
        c.set(0, b"k", vec![0; 500]);
        miss(&mut c, b"k");
    }

    #[test]
    fn a_lease_fills_its_key_once() {
        let mut c = cache(1000);
        let token = miss(&mut c, b"k");
        assert!(
            !c.fill(0, b"other", token, b"v".to_vec()),
            "bound to its key"
        );
        assert!(c.fill(0, b"k", token, b"v".to_vec()));
        assert_eq!(c.get(0, b"k"), hit(b"v"));
        assert!(!c.fill(0, b"k", token, b"w".to_vec()), "used up");
        assert_eq!(c.get(0, b"k"), hit(b"v"));
    }

    /// The stale set (§3.2.1): a client reads v1, then a write and its delete
    /// go through, then the client fills with v1. Nothing was cached when the
    /// delete came, and it must count all the same.
    #[test]
    fn a_delete_voids_the_lease() {
        let mut c = cache(1000);
        let old = miss(&mut c, b"k");
        c.delete(0, b"k");
        assert!(!c.fill(0, b"k", old, b"v1".to_vec()));
        let new = miss(&mut c, b"k");
        assert!(!c.fill(0, b"k", old, b"v1".to_vec()));
        assert!(c.fill(0, b"k", new, b"v2".to_vec()));
        assert_eq!(c.get(0, b"k"), hit(b"v2"));
    }

    /// A flush voids leases like a delete does, and the tokens go on counting.
    #[test]
    fn a_flush_leaves_nothing() {
        let mut c = cache(1000);
        c.set(0, b"cached", b"v".to_vec());
        c.set(0, b"stale", b"v".to_vec());
        c.delete(0, b"stale");
        let token = miss(&mut c, b"leased");
        c.flush();
        assert!(!c.fill(0, b"leased", token, b"v".to_vec()));
        for key in [&b"cached"[..], b"stale", b"leased"] {
            assert_ne!(miss(&mut c, key), token);
            assert_eq!(c.get(0, key), Lookup::Wait(None));
        }
    }

    /// An evicted key loses its lease as well, or a delete that came while
    /// it was gone would go unnoticed.
    #[test]
    fn eviction_voids_the_lease() {
        let mut c = cache(300);
        let token = miss(&mut c, b"k");
        c.set(0, b"big", vec![0; 150]);
        c.delete(0, b"k");
        assert!(!c.fill(0, b"k", token, b"v1".to_vec()));
        assert_eq!(c.get(0, b"big"), hit(&[0; 150]));
    }

    /// The herd (§3.2.1): of all the clients that miss, one goes to the
    /// database. If it never fills, another takes over once its time is up,
    /// and then the first one's fill comes too late.
    #[test]
    fn one_client_fetches_and_the_rest_wait() {
        let mut c = cache(1000);
        let first = miss(&mut c, b"k");
        for now in 0..LEASE {
            assert_eq!(c.get(now, b"k"), Lookup::Wait(None));
        }
        let Lookup::Miss(second) = c.get(LEASE, b"k") else {
            panic!("the lease ran out");
        };
        assert_eq!(c.get(LEASE, b"k"), Lookup::Wait(None));
        assert!(!c.fill(0, b"k", first, b"late".to_vec()));
        assert!(c.fill(0, b"k", second, b"v".to_vec()));
        assert_eq!(c.get(LEASE, b"k"), hit(b"v"));
    }

    /// A delete lets the next miss fetch at once, though the lease it voided
    /// had time left (L3).
    #[test]
    fn a_delete_ends_the_wait() {
        let mut c = cache(1000);
        miss(&mut c, b"k");
        assert_eq!(c.get(0, b"k"), Lookup::Wait(None));
        c.delete(0, b"k");
        miss(&mut c, b"k");
    }

    /// After a delete, one client fetches and the others can have the old
    /// value, marked as such, but only for `STALE`. A second delete doesn't
    /// extend that, and the fill ends it.
    #[test]
    fn a_deleted_value_is_served_as_stale_for_a_while() {
        let mut c = cache(1000);
        c.set(0, b"k", b"v1".to_vec());
        c.delete(0, b"k");
        miss(&mut c, b"k");
        let stale = Lookup::Wait(Some(b"v1".to_vec()));
        assert_eq!(c.get(1, b"k"), stale);
        c.delete(2, b"k");
        let Lookup::Miss(token) = c.get(2, b"k") else {
            panic!("the delete voided the lease");
        };
        assert_eq!(c.get(STALE - 1, b"k"), stale);
        assert_eq!(c.get(STALE, b"k"), Lookup::Wait(None));
        assert!(c.fill(0, b"k", token, b"v3".to_vec()));
        assert_eq!(c.get(STALE, b"k"), hit(b"v3"));
    }

    /// A value's age counts from its lease, since it was read after that.
    /// Once it is too old, one client fetches it again.
    #[test]
    fn a_value_is_handed_out_until_its_max_age() {
        let mut c = Cache::new(1000, LEASE, STALE, 20, 0);
        let token = miss(&mut c, b"k");
        assert!(c.fill(0, b"k", token, b"v1".to_vec()));
        c.set(3, b"set", b"v".to_vec());
        assert_eq!(c.get(19, b"k"), hit(b"v1"));
        let Lookup::Miss(token) = c.get(20, b"k") else {
            panic!("too old");
        };
        assert_eq!(c.get(21, b"k"), Lookup::Wait(None));
        assert!(c.fill(0, b"k", token, b"v2".to_vec()));
        assert_eq!(c.get(39, b"k"), hit(b"v2"));
        assert_eq!(c.get(22, b"set"), hit(b"v"));
        assert!(matches!(c.get(23, b"set"), Lookup::Miss(_)));
    }

    /// A delete just before the max age is up doesn't make the value last
    /// longer.
    #[test]
    fn a_stale_value_keeps_its_max_age() {
        let mut c = Cache::new(1000, LEASE, STALE, 20, 0);
        c.set(0, b"k", b"v1".to_vec());
        c.delete(18, b"k");
        assert!(matches!(c.get(18, b"k"), Lookup::Miss(_)));
        assert_eq!(c.get(19, b"k"), Lookup::Wait(Some(b"v1".to_vec())));
        assert_eq!(c.get(20, b"k"), Lookup::Wait(None));
    }

    /// Those who wait get the value straight from the fill, so one that is
    /// too old already is refused. The next miss gets a lease though this one
    /// had time left.
    #[test]
    fn a_fill_can_come_too_late_for_the_max_age() {
        let mut c = Cache::new(1000, 50, STALE, 20, 0);
        let token = miss(&mut c, b"k");
        assert_eq!(c.get(19, b"k"), Lookup::Wait(None));
        assert!(!c.fill(20, b"k", token, b"v1".to_vec()));
        assert!(matches!(c.get(20, b"k"), Lookup::Miss(_)));
    }

    /// One of each, and a flush, which doesn't reset the counts.
    #[test]
    fn everything_is_counted() {
        let mut c = cache(500);
        let old = miss(&mut c, b"k"); // miss
        c.get(0, b"k"); // wait
        c.delete(0, b"k");
        c.fill(0, b"k", old, b"v1".to_vec()); // refused
        let new = miss(&mut c, b"k"); // miss
        c.fill(0, b"k", new, b"v2".to_vec()); // fill
        c.get(0, b"k"); // hit
        c.delete(0, b"k");
        miss(&mut c, b"k"); // miss
        for _ in 0..4 {
            c.get(0, b"k"); // stale
        }
        c.set(0, b"big", vec![0; 380]); // eviction
        c.flush();
        let expected = Stats {
            hits: 1,
            misses: 3,
            waits: 1,
            stale: 4,
            fills: 1,
            refused: 1,
            evictions: 1,
        };
        assert_eq!(c.stats(), expected);
    }
}
