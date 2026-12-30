//! The cache over TCP: a thread per connection, all sharing the cache under
//! one lock, which is held only for the lookup or change itself, and not
//! while a get waits for a fill (L8).
// ponytail: one lock for the whole cache; split it by key hash if the lock,
// and not the sockets, ever limits throughput.

use crate::cache::{Cache, Lookup, Nanos, Token};
use crate::proto::{Request, encode_lookup, encode_stats, put_key};
use fl_server::frame;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub struct Config {
    /// The most the cache holds, in bytes.
    pub capacity: usize,
    /// How long one client may take to fill a key before another gets to.
    pub lease_time: Duration,
    /// How long a deleted value can be had as stale.
    pub stale_time: Duration,
    /// How old a value may get. `Duration::MAX` for any age.
    pub max_age: Duration,
}

struct Inner {
    cache: Cache,
    /// The gets that wait for each key's fill, longest first.
    waiting: HashMap<Vec<u8>, Vec<Waiter>>,
    last_waiter: u64,
}

struct Waiter {
    id: u64,
    /// Takes the value the key was filled with, or `None` for "look again".
    wake: Sender<Option<Vec<u8>>>,
}

struct Shared {
    inner: Mutex<Inner>,
    started: Instant,
    stop: AtomicBool,
}

/// A running server. Dropping it doesn't stop it; `stop` does.
pub struct Handle {
    shared: Arc<Shared>,
    addr: SocketAddr,
    accept: JoinHandle<()>,
}

impl Handle {
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Serves until the process ends.
    pub fn wait(self) {
        self.accept.join().expect("accept thread panicked");
    }

    /// Closes the listener and answers no further request. A connection is
    /// hung up on when it sends its next one.
    pub fn stop(self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr); // wake the accept loop
        self.accept.join().expect("accept thread panicked");
    }
}

/// Serves an empty cache on `listener`.
pub fn spawn(cfg: &Config, listener: TcpListener) -> io::Result<Handle> {
    let addr = listener.local_addr()?;
    let nanos = |d: Duration| Nanos::try_from(d.as_nanos()).unwrap_or(Nanos::MAX);
    // The standard library's only source of randomness.
    let first_token = RandomState::new().hash_one(0);
    let cache = Cache::new(
        cfg.capacity,
        nanos(cfg.lease_time),
        nanos(cfg.stale_time),
        nanos(cfg.max_age),
        first_token,
    );
    let shared = Arc::new(Shared {
        inner: Mutex::new(Inner {
            cache,
            waiting: HashMap::new(),
            last_waiter: 0,
        }),
        started: Instant::now(),
        stop: AtomicBool::new(false),
    });
    let accept = {
        let shared = shared.clone();
        thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stop.load(Ordering::SeqCst) {
                    return;
                }
                let Ok(stream) = stream else { continue };
                let shared = shared.clone();
                // An error on a connection ends that connection only.
                thread::spawn(move || serve(&shared, stream));
            }
        })
    };
    Ok(Handle {
        shared,
        addr,
        accept,
    })
}

fn serve(shared: &Shared, mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    while let Some(request) = frame::read(&mut stream)? {
        let Some(request) = Request::decode(&request) else {
            break;
        };
        if shared.stop.load(Ordering::SeqCst) {
            break;
        }
        frame::write(&mut stream, &shared.answer(request))?;
    }
    Ok(())
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().expect("a thread panicked in the cache")
    }

    /// Call it under the lock, so the cache never sees time go back.
    fn now(&self) -> Nanos {
        self.started.elapsed().as_nanos() as Nanos
    }

    fn answer(&self, request: Request) -> Vec<u8> {
        if let Request::Get(key, wait) = request {
            let wait = Duration::from_millis(wait.into());
            return encode_lookup(&self.get(&key, wait));
        }
        let mut inner = self.lock();
        let now = self.now();
        match request {
            Request::Get(..) => unreachable!("answered above"),
            Request::Fill(fills) => {
                let fill =
                    |(key, token, value): (Vec<u8>, _, _)| inner.fill(now, &key, token, value);
                return fills.into_iter().map(fill).map(u8::from).collect();
            }
            Request::Set(key, value) => inner.cache.set(now, &key, value),
            Request::Delete(keys) => inner.delete(now, &keys),
            Request::Follow(upto, keys) => {
                inner.delete(now, &keys);
                inner.cache.follow(upto);
            }
            Request::Followed => return inner.cache.followed().to_le_bytes().to_vec(),
            Request::Flush => {
                inner.cache.flush();
                for waiter in inner.waiting.drain().flat_map(|(_, waiters)| waiters) {
                    let _ = waiter.wake.send(None);
                }
            }
            Request::Stats => return encode_stats(&inner.cache.stats()),
            Request::GetMany(keys) => {
                let mut out = Vec::new();
                for key in keys {
                    let answer = encode_lookup(&inner.cache.get(now, &key));
                    if out.len() + 4 + answer.len() > frame::MAX {
                        break;
                    }
                    put_key(&mut out, &answer);
                }
                return out;
            }
        }
        vec![1]
    }

    /// Looks `key` up. While someone else is fetching it, waits for the fill
    /// for as long as `wait`.
    fn get(&self, key: &[u8], wait: Duration) -> Lookup {
        let give_up = Instant::now() + wait;
        loop {
            let mut inner = self.lock();
            let lookup = inner.cache.get(self.now(), key);
            let left = give_up.saturating_duration_since(Instant::now());
            if !matches!(lookup, Lookup::Wait(_)) || left.is_zero() {
                return lookup;
            }
            let (wake, woken) = channel();
            inner.last_waiter += 1;
            let id = inner.last_waiter;
            let waiters = inner.waiting.entry(key.to_vec()).or_default();
            waiters.push(Waiter { id, wake });
            drop(inner);
            match woken.recv_timeout(left) {
                Ok(Some(value)) => return Lookup::Hit(value),
                Ok(None) => {}
                // It looks once more, so if it was woken at this very moment
                // the lease it was woken for isn't left lying.
                Err(_) => self.lock().forget(key, id),
            }
        }
    }
}

impl Inner {
    /// Fills the key, and hands the value to everyone who waits for it.
    fn fill(&mut self, now: Nanos, key: &[u8], token: Token, value: Vec<u8>) -> bool {
        let taken = self.cache.fill(now, key, token, value.clone());
        if taken {
            for waiter in self.waiting.remove(key).into_iter().flatten() {
                let _ = waiter.wake.send(Some(value.clone()));
            }
        }
        taken
    }

    fn delete(&mut self, now: Nanos, keys: &[Vec<u8>]) {
        for key in keys {
            self.cache.delete(now, key);
            self.wake_one(key);
        }
    }

    /// After a delete nobody holds the lease, so one of those who wait has
    /// to come for it. The rest wait on, for its fill.
    fn wake_one(&mut self, key: &[u8]) {
        if let Some(waiters) = self.waiting.get_mut(key) {
            let _ = waiters.remove(0).wake.send(None);
            if waiters.is_empty() {
                self.waiting.remove(key);
            }
        }
    }

    fn forget(&mut self, key: &[u8], id: u64) {
        if let Some(waiters) = self.waiting.get_mut(key) {
            waiters.retain(|waiter| waiter.id != id);
            if waiters.is_empty() {
                self.waiting.remove(key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::decode_lookups;

    const LONG: Duration = Duration::from_secs(20);

    fn shared() -> Arc<Shared> {
        let minute = 60_000_000_000;
        Arc::new(Shared {
            inner: Mutex::new(Inner {
                cache: Cache::new(1 << 20, minute, minute, Nanos::MAX, 0),
                waiting: HashMap::new(),
                last_waiter: 0,
            }),
            started: Instant::now(),
            stop: AtomicBool::new(false),
        })
    }

    /// Starts `n` gets of `k` that wait, and returns once they all do.
    fn wait(shared: &Arc<Shared>, n: usize) -> Vec<JoinHandle<Lookup>> {
        let gets = (0..n)
            .map(|_| {
                let shared = shared.clone();
                thread::spawn(move || shared.get(b"k", LONG))
            })
            .collect();
        until_waiting(shared, n);
        gets
    }

    fn until_waiting(shared: &Shared, n: usize) {
        let give_up = Instant::now() + LONG;
        while shared.lock().waiting.get(&b"k"[..]).map_or(0, Vec::len) != n {
            assert!(Instant::now() < give_up);
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn lease(shared: &Shared) -> Token {
        match shared.get(b"k", Duration::ZERO) {
            Lookup::Miss(token) => token,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_fill_answers_everyone_who_waits() {
        let shared = shared();
        let token = lease(&shared);
        let gets = wait(&shared, 3);
        shared.answer(Request::Fill(vec![(b"k".to_vec(), token, b"v".to_vec())]));
        for get in gets {
            assert_eq!(get.join().unwrap(), Lookup::Hit(b"v".to_vec()));
        }
        assert!(shared.lock().waiting.is_empty());
    }

    /// The delete voids the lease that three gets wait on. One of them gets
    /// the next lease, and its fill answers the other two.
    #[test]
    fn a_delete_sends_one_waiter_to_fetch() {
        let shared = shared();
        let old = lease(&shared);
        let gets = wait(&shared, 3);
        shared.answer(Request::Delete(vec![b"k".to_vec()]));
        until_waiting(&shared, 2);
        assert!(!shared.lock().fill(0, b"k", old, b"old".to_vec()));
        let give_up = Instant::now() + LONG;
        while !gets.iter().any(JoinHandle::is_finished) {
            assert!(Instant::now() < give_up, "nobody was sent");
            thread::sleep(Duration::from_millis(1));
        }
        let (sent, rest): (Vec<_>, Vec<_>) = gets.into_iter().partition(|g| g.is_finished());
        let mut sent = sent.into_iter().map(|get| get.join().unwrap());
        let (Some(Lookup::Miss(token)), None) = (sent.next(), sent.next()) else {
            panic!("one get should have the lease");
        };
        shared.answer(Request::Fill(vec![(b"k".to_vec(), token, b"new".to_vec())]));
        for get in rest {
            assert_eq!(get.join().unwrap(), Lookup::Hit(b"new".to_vec()));
        }
    }

    /// The first to look again after a flush gets a lease, and the other
    /// waits for its fill.
    #[test]
    fn a_flush_leaves_nobody_waiting_for_a_lost_lease() {
        let shared = shared();
        lease(&shared);
        let gets = wait(&shared, 2);
        shared.answer(Request::Flush);
        until_waiting(&shared, 1);
        shared.answer(Request::Delete(vec![b"k".to_vec()]));
        for get in gets {
            assert!(matches!(get.join().unwrap(), Lookup::Miss(_)));
        }
    }

    /// Two values that fit in a frame each, but not together.
    #[test]
    fn a_get_of_many_ends_where_the_frame_does() {
        let shared = shared();
        shared.lock().cache = Cache::new(4 * frame::MAX, 1, 1, Nanos::MAX, 0);
        let big = vec![b'v'; frame::MAX / 2];
        let keys = [b"a".to_vec(), b"b".to_vec()];
        for key in &keys {
            shared.answer(Request::Set(key.clone(), big.clone()));
        }
        let answer = shared.answer(Request::GetMany(keys.to_vec()));
        assert!(answer.len() <= frame::MAX);
        assert_eq!(decode_lookups(&answer), Some(vec![Lookup::Hit(big)]));
    }

    #[test]
    fn a_wait_ends_and_leaves_nothing_behind() {
        let shared = shared();
        lease(&shared);
        let wait = Duration::from_millis(20);
        let start = Instant::now();
        assert_eq!(shared.get(b"k", wait), Lookup::Wait(None));
        assert!(start.elapsed() >= wait);
        assert!(shared.lock().waiting.is_empty());
    }
}
