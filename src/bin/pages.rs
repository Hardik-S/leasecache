//! `pages [--keys N] [--clients N] [--secs N] [--rounds N]`: each client reads
//! pages of N keys in a loop, one key at a time or all at once, taking turns
//! for `rounds` rounds. Prints how long a page took with every key cached,
//! with none, and with the cache down.

use leasecache::client::CacheClient;
use leasecache::local::Cluster;
use leasecache::server::{self, Config};
use leasecache::store::Store;
use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str, default: u64| -> u64 {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .map_or(default, |v| v.parse().expect("flags take numbers"))
    };
    let (keys, clients) = (flag("--keys", 24), flag("--clients", 8));
    let time = Duration::from_secs(flag("--secs", 1));
    let cluster = Cluster::start("pages", 10_000).expect("start a cluster");
    let cfg = Config {
        capacity: 64 << 20,
        lease_time: Duration::from_secs(60),
        stale_time: Duration::from_secs(60),
        max_age: Duration::MAX,
    };
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let cache = server::spawn(&cfg, listener).expect("start the cache");
    let mut store = store(&cluster, cache.addr());
    let page: Vec<Vec<u8>> = (0..keys).map(|i| format!("key{i}").into_bytes()).collect();
    for key in &page {
        store.put(key, &[b'v'; 100]).expect("put");
    }
    println!("{clients} clients, pages of {keys} keys");
    println!("cached  way           pages     p50 ms     p99 ms");
    // Nobody listens there any more.
    let down = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let down = down.local_addr().expect("a bound address");
    for _ in 0..flag("--rounds", 5) {
        for cached in ["all", "none", "down"] {
            let addr = if cached == "down" { down } else { cache.addr() };
            for many in [false, true] {
                let mut took: Vec<Duration> = thread::scope(|s| {
                    let run = || read_pages(&cluster, addr, &page, cached == "none", many, time);
                    let readers: Vec<_> = (0..clients).map(|_| s.spawn(run)).collect();
                    let each = readers.into_iter().map(|r| r.join().expect("a reader"));
                    each.flatten().collect()
                });
                took.sort_unstable();
                let at = |q: f64| took[((took.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
                println!(
                    "{:<7} {:<10} {:>8} {:>10.2} {:>10.2}",
                    cached,
                    if many { "get_many" } else { "get" },
                    took.len(),
                    at(0.5),
                    at(0.99),
                );
            }
        }
    }
    cache.stop();
    cluster.stop().expect("stop the cluster");
}

/// No client takes a slow machine for a dead cache.
fn store(cluster: &Cluster, addr: SocketAddr) -> Store {
    let mut cache = CacheClient::new(addr);
    cache.timeout = Duration::from_secs(1);
    let mut store = Store::new(cluster.client(), cache);
    store.patience = Duration::from_secs(60);
    // The warm-up finds out that a cache is down, and no page does.
    store.retry = Duration::from_secs(3600);
    store
}

fn read_pages(
    cluster: &Cluster,
    addr: SocketAddr,
    page: &[Vec<u8>],
    flush: bool,
    many: bool,
    time: Duration,
) -> Vec<Duration> {
    let mut store = store(cluster, addr);
    let mut flusher = CacheClient::new(addr);
    let keys: Vec<&[u8]> = page.iter().map(Vec::as_slice).collect();
    store.get_many(&keys).expect("warm up");
    let mut took = Vec::new();
    let end = Instant::now() + time;
    while Instant::now() < end {
        if flush {
            flusher.flush().expect("flush");
        }
        let start = Instant::now();
        if many {
            store.get_many(&keys).expect("get_many");
        } else {
            for key in &keys {
                store.get(key).expect("get");
            }
        }
        took.push(start.elapsed());
    }
    took
}
