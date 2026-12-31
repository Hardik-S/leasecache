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
    /// The cache, then the spare if there is one.
    caches: Vec<Side>,
    /// Which of them answered last. Its leases mean nothing to the other.
    using: usize,
    /// How long to wait for someone else's fill before reading the database.
    pub patience: Duration,
    /// How long reads leave a cache alone after it failed (L9).
    pub retry: Duration,
    /// How many keys were read from the database.
    pub db_reads: u64,
}

struct Side {
    client: CacheClient,
    /// When it failed, if that was its last answer.
    failed: Option<Instant>,
}

impl Store {
    pub fn new(db: Client, cache: CacheClient) -> Store {
        Store {
            db,
            caches: vec![Side {
                client: cache,
                failed: None,
            }],
            using: 0,
            patience: Duration::from_millis(500),
            retry: Duration::from_secs(1),
            db_reads: 0,
        }
    }

    /// Reads go to `spare` while the cache fails, and not to the database
    /// (L14). Its server needs a short max age: writers that do reach the
    /// cache don't delete from the spare.
    pub fn with_spare(mut self, spare: CacheClient) -> Store {
        self.caches.truncate(1);
        self.caches.push(Side {
            client: spare,
            failed: None,
        });
        self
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

    /// `get` for each key, with one request to the cache for all of them, one
    /// to the database for all that missed, and one to fill those.
    ///
    /// It fills every key it got a lease for before it waits for anyone
    /// else's fill. Otherwise a slow fill of one key would hold up everyone who
    /// waits for the others (L12).
    pub fn get_many(&mut self, keys: &[&[u8]]) -> io::Result<Vec<Option<Vec<u8>>>> {
        let asked: Vec<Vec<u8>> = keys.iter().map(|key| key.to_vec()).collect();
        let Some(found) = self.ask(|cache| cache.get_many(asked.clone())) else {
            return self.read_db_many(keys.iter().copied());
        };
        let mut values = vec![None; keys.len()];
        let (mut missed, mut later) = (Vec::new(), Vec::new());
        let mut found = found.into_iter();
        for (i, value) in values.iter_mut().enumerate() {
            match found.next() {
                Some(Lookup::Hit(cached)) => match decode(&cached) {
                    Ok(decoded) => *value = decoded,
                    // Read invalid hits in the same batch, but we have no lease to fill them.
                    Err(()) => missed.push((i, None)),
                },
                Some(Lookup::Miss(token)) => missed.push((i, Some(token))),
                Some(Lookup::Wait(_)) | None => later.push(i),
            }
        }
        if !missed.is_empty() {
            // After all the leases, as in `fetch`.
            let read = self.read_db_many(missed.iter().map(|&(i, _)| keys[i]))?;
            let mut fills = Vec::new();
            for ((i, token), value) in missed.into_iter().zip(read) {
                if let Some(token) = token {
                    fills.push((keys[i].to_vec(), token, encode(value.as_deref())));
                }
                values[i] = value;
            }
            if !fills.is_empty() {
                self.ask_one(self.using, |cache| cache.fill_many(fills));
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
    /// dies first, the daemon still does it (L5). If it fails, others may be
    /// reading from the spare, so the key is deleted there.
    fn write(&mut self, op: Op) -> io::Result<Reply> {
        let key = op.key().to_vec();
        let written = self.db.call(op);
        for i in 0..self.caches.len() {
            let deleted = self.ask_one(i, |cache| cache.delete(vec![key.clone()]));
            if deleted.is_some() {
                break;
            }
        }
        written
    }

    fn lookup(&mut self, key: &[u8], wait: Duration) -> Option<Lookup> {
        self.ask(|cache| cache.get_waiting(key, wait))
    }

    /// Asks the first cache that answers. One that failed a moment ago isn't
    /// asked: if it hangs, it would cost every read a timeout. `None` if that
    /// leaves nobody.
    fn ask<T>(&mut self, question: impl Fn(&mut CacheClient) -> io::Result<T>) -> Option<T> {
        (0..self.caches.len()).find_map(|i| {
            let failed = self.caches[i].failed;
            if failed.is_some_and(|at| at.elapsed() < self.retry) {
                return None;
            }
            self.using = i;
            self.ask_one(i, &question)
        })
    }

    /// Asks that one whatever it did before, and takes note if it fails.
    fn ask_one<T>(
        &mut self,
        i: usize,
        question: impl FnOnce(&mut CacheClient) -> io::Result<T>,
    ) -> Option<T> {
        let side = &mut self.caches[i];
        let answer = question(&mut side.client);
        side.failed = answer.is_err().then(Instant::now);
        answer.ok()
    }

    /// The read comes after the lease, which is what makes the fill safe: it
    /// sees every write whose delete came before the lease (L2).
    fn fetch(&mut self, key: &[u8], token: Token) -> io::Result<Option<Vec<u8>>> {
        let value = self.read_db(key)?;
        let cached = encode(value.as_deref());
        self.ask_one(self.using, |cache| cache.fill(key, token, &cached));
        Ok(value)
    }

    fn decode_or_read(&mut self, key: &[u8], cached: &[u8]) -> io::Result<Option<Vec<u8>>> {
        decode(cached).or_else(|_| self.read_db(key))
    }

    fn read_db(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.db_reads += 1;
        self.db.get(key)
    }

    /// In one request, unless the database says that it is too big for one.
    fn read_db_many<'a>(
        &mut self,
        keys: impl Iterator<Item = &'a [u8]>,
    ) -> io::Result<Vec<Option<Vec<u8>>>> {
        let keys: Vec<Vec<u8>> = keys.map(<[u8]>::to_vec).collect();
        match self.db.get_many(keys.clone()) {
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                keys.iter().map(|key| self.read_db(key)).collect()
            }
            read => {
                self.db_reads += keys.len() as u64;
                read
            }
        }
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
