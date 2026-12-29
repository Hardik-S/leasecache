//! What an application uses: faultline with the cache beside it (L2). Reads
//! ask the cache first. Writes go to the database and then delete the key.

use crate::cache::{Lookup, Token};
use crate::client::CacheClient;
use fl_kv::{Op, Reply};
use fl_server::client::Client;
use std::io;
use std::time::{Duration, Instant};

/// How long the cache server may hold a get back at a time (L8). Between two
/// of these, a client notices that a lease has run out.
const WAIT: Duration = Duration::from_millis(100);

/// The cache only ever makes this faster: none of its errors are returned.
pub struct Store {
    db: Client,
    cache: CacheClient,
    /// How long to wait for someone else's fill before reading the database.
    pub patience: Duration,
    /// How long reads leave the cache alone after it failed (L9).
    pub retry: Duration,
    failed: Option<Instant>,
    /// How many reads went to the database.
    pub db_reads: u64,
}

impl Store {
    pub fn new(db: Client, cache: CacheClient) -> Store {
        Store {
            db,
            cache,
            patience: Duration::from_millis(500),
            retry: Duration::from_secs(1),
            failed: None,
            db_reads: 0,
        }
    }

    pub fn get(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let give_up = Instant::now() + self.patience;
        loop {
            let left = give_up.saturating_duration_since(Instant::now());
            match self.lookup(key, left.min(WAIT)) {
                Some(Lookup::Hit(cached)) => return self.decode_or_read(key, &cached),
                Some(Lookup::Miss(token)) => return self.fetch(key, token),
                Some(Lookup::Wait(_)) if Instant::now() < give_up => {}
                Some(Lookup::Wait(_)) | None => return self.read_db(key),
            }
        }
    }

    /// Like `get`, but rather than wait for someone else's fill it takes the
    /// value from before the last write, if that is still around. The bool
    /// says whether it did (L4).
    pub fn get_maybe_stale(&mut self, key: &[u8]) -> io::Result<(Option<Vec<u8>>, bool)> {
        let (cached, stale) = match self.lookup(key, Duration::ZERO) {
            Some(Lookup::Hit(cached)) => (cached, false),
            Some(Lookup::Miss(token)) => return Ok((self.fetch(key, token)?, false)),
            Some(Lookup::Wait(Some(stale))) => (stale, true),
            Some(Lookup::Wait(None)) | None => return Ok((self.get(key)?, false)),
        };
        match decode(&cached) {
            Ok(value) => Ok((value, stale)),
            Err(()) => Ok((self.read_db(key)?, false)),
        }
    }

    /// `get` for each key, with one round trip to the cache for all of them.
    ///
    /// It fills every key it got a lease for before it waits for anyone
    /// else's fill. Otherwise a slow fill of one key would hold up everyone who
    /// waits for the others (L12).
    pub fn get_many(&mut self, keys: &[&[u8]]) -> io::Result<Vec<Option<Vec<u8>>>> {
        let asked = keys.iter().map(|key| key.to_vec()).collect();
        let found = self.ask(|cache| cache.get_many(asked)).unwrap_or_default();
        let mut values = vec![None; keys.len()];
        let mut later = Vec::new();
        let mut found = found.into_iter();
        for (i, key) in keys.iter().enumerate() {
            match found.next() {
                Some(Lookup::Hit(cached)) => values[i] = self.decode_or_read(key, &cached)?,
                Some(Lookup::Miss(token)) => values[i] = self.fetch(key, token)?,
                Some(Lookup::Wait(_)) | None => later.push(i),
            }
        }
        for i in later {
            values[i] = self.get(keys[i])?;
        }
        Ok(values)
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.write(Op::Put(key.to_vec(), value.to_vec())).map(drop)
    }

    pub fn delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.write(Op::Delete(key.to_vec())).map(drop)
    }

    /// Sets `key` to `new` if it holds `expect`, and says whether it did.
    /// `None` is an absent key, on either side.
    ///
    /// `expect` may come from a cached read: the database compares it. If it
    /// was stale, the cas fails and takes the stale value out of the cache,
    /// so reading again and retrying gets somewhere (L10).
    pub fn cas(
        &mut self,
        key: &[u8],
        expect: Option<&[u8]>,
        new: Option<&[u8]>,
    ) -> io::Result<bool> {
        let op = Op::Cas {
            key: key.to_vec(),
            expect: expect.map(<[u8]>::to_vec),
            new: new.map(<[u8]>::to_vec),
        };
        match self.write(op)? {
            Reply::Cas(matched) => Ok(matched),
            reply => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the database answered a cas with {reply:?}"),
            )),
        }
    }

    /// After an error the write may or may not have taken effect, so the key
    /// is deleted from the cache either way. If that fails, or this process
    /// dies first, the daemon still does it (L5).
    fn write(&mut self, op: Op) -> io::Result<Reply> {
        let key = op.key().to_vec();
        let written = self.db.call(op);
        let deleted = self.cache.delete(vec![key]);
        self.answer(deleted);
        written
    }

    fn lookup(&mut self, key: &[u8], wait: Duration) -> Option<Lookup> {
        self.ask(|cache| cache.get_waiting(key, wait))
    }

    /// `None` if the cache can't be asked, or failed a moment ago: one that
    /// hangs would otherwise cost every read a timeout.
    fn ask<T>(&mut self, question: impl FnOnce(&mut CacheClient) -> io::Result<T>) -> Option<T> {
        if self.failed.is_some_and(|at| at.elapsed() < self.retry) {
            return None;
        }
        let found = question(&mut self.cache);
        self.answer(found)
    }

    /// Takes note if the cache failed.
    fn answer<T>(&mut self, result: io::Result<T>) -> Option<T> {
        self.failed = result.is_err().then(Instant::now);
        result.ok()
    }

    /// The read comes after the lease, which is what makes the fill safe: it
    /// sees every write whose delete came before the lease (L2).
    fn fetch(&mut self, key: &[u8], token: Token) -> io::Result<Option<Vec<u8>>> {
        let value = self.read_db(key)?;
        let filled = self.cache.fill(key, token, &encode(value.as_deref()));
        self.answer(filled);
        Ok(value)
    }

    fn decode_or_read(&mut self, key: &[u8], cached: &[u8]) -> io::Result<Option<Vec<u8>>> {
        decode(cached).or_else(|_| self.read_db(key))
    }

    fn read_db(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.db_reads += 1;
        self.db.get(key)
    }
}

/// `0` for a key that isn't in the database, or `1 | value`. Absent keys are
/// cached too, or each read of one would be a miss that nobody fills.
fn encode(value: Option<&[u8]>) -> Vec<u8> {
    match value {
        None => vec![0],
        Some(value) => [&[1], value].concat(),
    }
}

/// Only an exact negative entry can establish absence. Invalid bytes tell
/// us nothing about the key, so the caller must consult the database.
fn decode(cached: &[u8]) -> Result<Option<Vec<u8>>, ()> {
    match cached {
        [0] => Ok(None),
        [1, value @ ..] => Ok(Some(value.to_vec())),
        _ => Err(()),
    }
}
