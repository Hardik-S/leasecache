//! The cache itself (L6): a map with a byte limit that evicts the least
//! recently used key first.

use std::collections::{BTreeMap, HashMap};

/// What a key costs besides its own bytes and its value's: roughly the two
/// map entries. Without it, a million empty values would count as nothing.
const OVERHEAD: usize = 100;

struct Slot {
    value: Vec<u8>,
    /// When it was last used, as a key into `order`.
    used: u64,
}

pub struct Cache {
    slots: HashMap<Vec<u8>, Slot>,
    /// Every key, by when it was last used.
    order: BTreeMap<u64, Vec<u8>>,
    /// Counts uses. It has nothing to do with time.
    uses: u64,
    bytes: usize,
    capacity: usize,
}

fn cost(key: &[u8], value: &[u8]) -> usize {
    // The key is held twice, in `slots` and in `order`.
    OVERHEAD + 2 * key.len() + value.len()
}

impl Cache {
    /// A cache that holds at most `capacity` bytes.
    pub fn new(capacity: usize) -> Cache {
        Cache {
            slots: HashMap::new(),
            order: BTreeMap::new(),
            uses: 0,
            bytes: 0,
            capacity,
        }
    }

    pub fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        let slot = self.slots.get_mut(key)?;
        let key = self.order.remove(&slot.used).expect("every slot is in it");
        self.uses += 1;
        slot.used = self.uses;
        self.order.insert(slot.used, key);
        Some(slot.value.clone())
    }

    /// Caches `value`, evicting other keys to make room. One too big for the
    /// whole cache is not kept, and nor is the value it was to replace.
    pub fn set(&mut self, key: &[u8], value: Vec<u8>) {
        self.delete(key);
        let cost = cost(key, &value);
        if cost > self.capacity {
            return;
        }
        while self.bytes + cost > self.capacity {
            let (_, oldest) = self.order.first_key_value().expect("bytes > 0");
            let oldest = oldest.clone();
            self.delete(&oldest);
        }
        self.uses += 1;
        self.bytes += cost;
        self.order.insert(self.uses, key.to_vec());
        let used = self.uses;
        self.slots.insert(key.to_vec(), Slot { value, used });
    }

    pub fn delete(&mut self, key: &[u8]) {
        if let Some(slot) = self.slots.remove(key) {
            self.order.remove(&slot.used);
            self.bytes -= cost(key, &slot.value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Room for three keys: the fourth evicts the one that went unused
    /// longest, which is not the one that was set first.
    #[test]
    fn the_least_recently_used_key_goes_first() {
        let mut c = Cache::new(3 * cost(b"a", b"1"));
        for key in [b"a", b"b", b"c"] {
            c.set(key, b"1".to_vec());
        }
        assert_eq!(c.get(b"a"), Some(b"1".to_vec()));
        c.set(b"d", b"1".to_vec());
        assert_eq!(c.get(b"b"), None);
        for key in [b"a", b"c", b"d"] {
            assert_eq!(c.get(key), Some(b"1".to_vec()));
        }
    }

    /// Whatever is set, replaced and deleted, the byte count is what is
    /// held, and within the limit.
    #[test]
    fn bytes_are_counted_and_bounded() {
        let mut c = Cache::new(1000);
        for i in 0..500usize {
            let key = [(i * 7 % 13) as u8];
            match i % 5 {
                0 => c.delete(&key),
                _ => c.set(&key, vec![0; i * 31 % 400]),
            }
            let held: usize = c.slots.iter().map(|(k, s)| cost(k, &s.value)).sum();
            assert_eq!(c.bytes, held);
            assert!(held <= 1000);
            assert_eq!(c.order.len(), c.slots.len());
        }
        assert!(!c.slots.is_empty());
    }

    #[test]
    fn a_value_too_big_to_keep_still_replaces_the_old_one() {
        let mut c = Cache::new(500);
        c.set(b"k", b"old".to_vec());
        c.set(b"k", vec![0; 500]);
        assert_eq!(c.get(b"k"), None);
    }
}
