//! The hot-key experiment (L7): many clients read one key in a loop while a
//! writer keeps overwriting it.
//!
//! The value is a version number, so a reader can tell how old what it got
//! is. The writer announces a version once its write and its delete are both
//! done. A read that began after that and still returns an older version is
//! stale.

use crate::cache::Lookup;
use crate::client::CacheClient;
use crate::local::Cluster;
use crate::server::{self, Config};
use crate::store::Store;
use fl_server::client::Client;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::thread;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
    /// A miss reads the database and sets the value, as before leases.
    Plain,
    /// `Store::get`.
    Leases,
    /// `Store::get_maybe_stale`.
    StaleAllowed,
}

#[derive(Default)]
pub struct Report {
    pub writes: u64,
    pub db_reads: u64,
    /// Reads that returned a stale value and didn't say so.
    pub stale: u64,
    /// Reads that returned an old value marked as such.
    pub marked: u64,
    /// How long each read took, shortest first.
    pub took: Vec<Duration>,
}

pub struct Load {
    pub readers: usize,
    /// How long a reader waits between reads. Without a wait, a few dozen
    /// readers that all hit take every core, the database's nodes get no
    /// time for their heartbeats, and it is the elections that are measured.
    pub think: Duration,
    /// How long the writer waits between writes.
    pub pause: Duration,
    pub time: Duration,
}

/// Runs the readers and the writer against `cluster`, with a new cache.
pub fn run(cluster: &Cluster, way: Way, load: &Load) -> io::Result<Report> {
    // No lease runs out and nobody loses patience, however slow the machine.
    let cfg = Config {
        capacity: 1 << 20,
        lease_time: Duration::from_secs(60),
        stale_time: Duration::from_secs(60),
        max_age: Duration::MAX,
    };
    let cache = server::spawn(&cfg, TcpListener::bind("127.0.0.1:0")?)?;
    let addr = cache.addr();
    // Its own key, so what the runs before this one wrote doesn't matter.
    let key = format!("hot-{addr}").into_bytes();
    let mut writer = store(cluster, addr);
    writer.put(&key, &0u64.to_le_bytes())?;

    let (done, announced) = (AtomicBool::new(false), AtomicU64::new(0));
    let mut report = thread::scope(|s| {
        let handles: Vec<_> = (0..load.readers)
            .map(|_| s.spawn(|| read(cluster, addr, way, load.think, &key, &done, &announced)))
            .collect();
        let end = Instant::now() + load.time;
        let mut wrote = Ok(());
        while Instant::now() < end && wrote.is_ok() {
            let version = announced.load(SeqCst) + 1;
            wrote = writer.put(&key, &version.to_le_bytes());
            announced.store(version, SeqCst);
            thread::sleep(load.pause);
        }
        done.store(true, SeqCst); // before any return, or the readers go on
        let mut total = Report::default();
        for handle in handles {
            let one = handle.join().expect("a reader panicked")?;
            total.db_reads += one.db_reads;
            total.stale += one.stale;
            total.marked += one.marked;
            total.took.extend(one.took);
        }
        wrote.map(|()| total)
    })?;
    report.took.sort_unstable();
    report.writes = announced.load(SeqCst);
    cache.stop();
    Ok(report)
}

fn store(cluster: &Cluster, cache: SocketAddr) -> Store {
    let mut store = Store::new(cluster.client(), cache_client(cache));
    store.patience = Duration::from_secs(60);
    store
}

/// With many threads on few cores an answer can take a while, and a reader
/// that took the cache for dead would go to the database.
fn cache_client(addr: SocketAddr) -> CacheClient {
    let mut client = CacheClient::new(addr);
    client.timeout = Duration::from_secs(10);
    client
}

fn read(
    cluster: &Cluster,
    addr: SocketAddr,
    way: Way,
    think: Duration,
    key: &[u8],
    done: &AtomicBool,
    announced: &AtomicU64,
) -> io::Result<Report> {
    let mut store = store(cluster, addr);
    let (mut db, mut cache) = (cluster.client(), cache_client(addr));
    let mut report = Report::default();
    while !done.load(SeqCst) {
        let newest = announced.load(SeqCst);
        let start = Instant::now();
        let (value, marked) = match way {
            Way::Plain => plain_get(&mut cache, &mut db, key, &mut report.db_reads)?,
            Way::Leases => (store.get(key)?, false),
            Way::StaleAllowed => store.get_maybe_stale(key)?,
        };
        report.took.push(start.elapsed());
        let value = value.expect("written before the readers started");
        let version = u64::from_le_bytes(value.try_into().expect("a version"));
        report.marked += u64::from(marked);
        report.stale += u64::from(!marked && version < newest);
        thread::sleep(think);
    }
    report.db_reads += store.db_reads;
    Ok(report)
}

/// The cache gives out leases on misses all the same, but nobody here looks
/// at them.
fn plain_get(
    cache: &mut CacheClient,
    db: &mut Client,
    key: &[u8],
    db_reads: &mut u64,
) -> io::Result<(Option<Vec<u8>>, bool)> {
    if let Lookup::Hit(value) = cache.get(key)? {
        return Ok((Some(value), false));
    }
    *db_reads += 1;
    let value = db.get(key)?;
    if let Some(value) = &value {
        cache.set(key, value)?;
    }
    Ok((value, false))
}
