//! The store client and the daemon on a real 3-node faultline cluster and a real cache
//! server, all on loopback.

use fl_server::client::Client;
use fl_server::server as faultline;
use fl_server::tail::Tail;
use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use leasecache::daemon::Daemon;
use leasecache::server::{self, Config, Handle};
use leasecache::store::Store;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::{Duration, Instant};

struct Cluster {
    nodes: Vec<faultline::Handle>,
    addrs: Vec<SocketAddr>,
    dir: PathBuf,
}

impl Cluster {
    /// `name` keeps the files of tests that run at the same time apart.
    fn start(name: &str, snap_every: u64) -> Cluster {
        let dir = std::env::temp_dir().join(format!("leasecache-{name}-{}", std::process::id()));
        let listeners: Vec<TcpListener> = (0..3)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        let nodes = (0..3).zip(listeners).map(|(id, listener)| {
            let cfg = faultline::Config {
                id,
                addrs: addrs.clone(),
                dir: dir.join(id.to_string()),
                snap_every,
            };
            faultline::spawn(cfg, listener).unwrap()
        });
        Cluster {
            nodes: nodes.collect(),
            addrs,
            dir,
        }
    }

    fn client(&self) -> Client {
        Client::new(self.addrs.clone())
    }

    fn stop(self) {
        for node in self.nodes {
            node.stop().unwrap();
        }
        std::fs::remove_dir_all(self.dir).unwrap();
    }
}

fn serve(addr: &str) -> Handle {
    let cfg = Config {
        capacity: 1 << 20,
        lease_time: Duration::from_secs(60),
        stale_time: Duration::from_secs(60),
    };
    server::spawn(&cfg, TcpListener::bind(addr).unwrap()).unwrap()
}

/// Reads come from the cache once they were read, absent keys included, and
/// a write is seen by the next read of any client.
#[test]
fn reads_are_cached_and_writes_are_seen() {
    let cluster = Cluster::start("reads", 10_000);
    let cache = serve("127.0.0.1:0");
    let store = || Store::new(cluster.client(), CacheClient::new(cache.addr()));
    let (mut a, mut b) = (store(), store());
    assert_eq!(a.get(b"k").unwrap(), None);
    // Written behind the cache's back, so the cache is where None is from.
    cluster.client().put(b"k", b"hidden").unwrap();
    assert_eq!(b.get(b"k").unwrap(), None);

    a.put(b"k", b"v1").unwrap();
    assert_eq!(b.get(b"k").unwrap(), Some(b"v1".to_vec()));
    b.put(b"k", b"").unwrap();
    assert_eq!(a.get(b"k").unwrap(), Some(vec![]), "empty isn't absent");
    cache.stop();
    cluster.stop();
}

/// A client that took the lease and died holds the others up for only as
/// long as their patience lasts, or not at all if they take a stale value.
#[test]
fn a_dead_lease_holder_is_waited_for_only_so_long() {
    let cluster = Cluster::start("holder", 10_000);
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), CacheClient::new(cache.addr()));
    store.patience = Duration::from_millis(50);
    store.put(b"k", b"old").unwrap();
    store.get(b"k").unwrap();
    store.put(b"k", b"new").unwrap();
    let mut dead = CacheClient::new(cache.addr());
    assert!(matches!(dead.get(b"k").unwrap(), Lookup::Miss(_)));

    let stale = store.get_maybe_stale(b"k").unwrap();
    assert_eq!(stale, (Some(b"old".to_vec()), true));
    assert_eq!(store.get(b"k").unwrap(), Some(b"new".to_vec()));
    assert!(matches!(dead.get(b"k").unwrap(), Lookup::Wait(_)));
    cache.stop();
    cluster.stop();
}

/// With the cache gone, everything still works.
#[test]
fn the_cache_can_be_down() {
    let cluster = Cluster::start("down", 10_000);
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), CacheClient::new(cache.addr()));
    store.put(b"k", b"v1").unwrap();
    store.get(b"k").unwrap();
    cache.stop();
    store.put(b"k", b"v2").unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"v2".to_vec()));
    let maybe_stale = store.get_maybe_stale(b"k").unwrap();
    assert_eq!(maybe_stale, (Some(b"v2".to_vec()), false));
    cluster.stop();
}

/// Steps the daemon until `key` is no longer cached.
fn step_until_deleted(daemon: &mut Daemon, cache: &mut CacheClient, key: &[u8]) {
    let give_up = Instant::now() + Duration::from_secs(10);
    while matches!(cache.get(key).unwrap(), Lookup::Hit(_)) {
        assert!(Instant::now() < give_up, "still cached");
        // A node that has just started may not know a leader yet.
        if !daemon.step().unwrap_or(false) {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

/// A writer that dies before its delete leaves an old value behind, and the
/// daemon removes it. While the cache is down the daemon keeps its place, so
/// the delete comes once the cache is back.
#[test]
fn the_daemon_deletes_what_a_dead_writer_left() {
    let cluster = Cluster::start("daemon", 10_000);
    let cache = serve("127.0.0.1:0");
    let addr = cache.addr();
    let mut client = CacheClient::new(addr);
    let mut daemon = Daemon::new(Tail::new(cluster.addrs.clone()), CacheClient::new(addr));
    let mut store = Store::new(cluster.client(), CacheClient::new(addr));
    store.put(b"k", b"v1").unwrap();
    store.get(b"k").unwrap();
    cluster.client().put(b"k", b"v2").unwrap(); // and no delete
    assert_eq!(store.get(b"k").unwrap(), Some(b"v1".to_vec()));
    step_until_deleted(&mut daemon, &mut client, b"k");
    assert_eq!(store.get(b"k").unwrap(), Some(b"v2".to_vec()));

    while daemon.step().unwrap() {} // up to date with the node it asks
    cluster.client().put(b"k", b"v3").unwrap();
    cache.stop();
    // Nothing to report until that node has heard of the write.
    let give_up = Instant::now() + Duration::from_secs(10);
    while daemon.step().is_ok() {
        assert!(Instant::now() < give_up, "the write never arrived");
    }
    let cache = serve(&addr.to_string());
    let _ = client.get(b"k"); // its connection was to the old server
    client.set(b"k", b"old").unwrap();
    step_until_deleted(&mut daemon, &mut client, b"k");
    cache.stop();
    cluster.stop();
}

/// With the start of the log gone, a key could have been written without the
/// daemon knowing: one that no log entry names goes too.
#[test]
fn the_daemon_flushes_when_the_log_was_compacted() {
    let cluster = Cluster::start("compacted", 5);
    let cache = serve("127.0.0.1:0");
    let mut db = cluster.client();
    for i in 0..50u8 {
        db.put(b"written", &[i]).unwrap();
    }
    let mut client = CacheClient::new(cache.addr());
    client.set(b"other", b"v").unwrap();
    let tail = Tail::new(cluster.addrs.clone());
    let mut daemon = Daemon::new(tail, CacheClient::new(cache.addr()));
    step_until_deleted(&mut daemon, &mut client, b"other");
    cache.stop();
    cluster.stop();
}
