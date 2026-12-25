//! The cache over TCP: a thread per connection, all sharing the cache under
//! one lock, which is held only for the lookup or change itself.
// ponytail: one lock for the whole cache; split it by key hash if the lock,
// and not the sockets, ever limits throughput.

use crate::cache::{Cache, Nanos};
use crate::proto::{Request, encode_lookup, encode_stats};
use fl_server::frame;
use std::hash::{BuildHasher, RandomState};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub struct Config {
    /// The most the cache holds, in bytes.
    pub capacity: usize,
    /// How long one client may take to fill a key before another gets to.
    pub lease_time: Duration,
    /// How long a deleted value can be had as stale.
    pub stale_time: Duration,
}

struct Shared {
    cache: Mutex<Cache>,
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
        first_token,
    );
    let shared = Arc::new(Shared {
        cache: Mutex::new(cache),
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
    fn answer(&self, request: Request) -> Vec<u8> {
        let mut cache = self.cache.lock().expect("a thread panicked in the cache");
        // Read under the lock, so the cache never sees time go back.
        let now = self.started.elapsed().as_nanos() as Nanos;
        match request {
            Request::Get(key) => {
                let lookup = cache.get(now, &key);
                drop(cache);
                return encode_lookup(&lookup);
            }
            Request::Fill(key, token, value) => {
                return vec![u8::from(cache.fill(&key, token, value))];
            }
            Request::Set(key, value) => cache.set(&key, value),
            Request::Delete(keys) => {
                for key in keys {
                    cache.delete(now, &key);
                }
            }
            Request::Flush => cache.flush(),
            Request::Stats => return encode_stats(&cache.stats()),
        }
        vec![1]
    }
}
