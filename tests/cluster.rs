//! The store client on a real 3-node faultline cluster and a real cache
//! server, all on loopback.

use fl_server::client::Client;
use fl_server::server as faultline;
use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use leasecache::server::{self, Config, Handle};
use leasecache::store::Store;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::Duration;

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
