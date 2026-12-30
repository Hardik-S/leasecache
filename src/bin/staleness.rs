//! `staleness [--writes N]`: how long a value stays cached after a writer
//! that dies before its delete overwrote it, so that only the daemon removes
//! it (L5). Timed from the write's answer, against a 3-node cluster on
//! loopback, with the daemon following each node in turn.

use fl_server::tail::Tail;
use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use leasecache::daemon::{Daemon, IDLE};
use leasecache::local::Cluster;
use leasecache::server::{self, Config};
use std::error::Error;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let writes: usize = match &args[..] {
        [] => 300,
        [flag, n] if flag == "--writes" => n.parse()?,
        _ => return Err("usage: staleness [--writes N]".into()),
    };
    let cluster = Cluster::start("staleness", 10_000)?;
    let cfg = Config {
        capacity: 1 << 20,
        lease_time: Duration::from_secs(2),
        stale_time: Duration::from_secs(2),
        max_age: Duration::MAX,
    };
    let cache = server::spawn(&cfg, TcpListener::bind("127.0.0.1:0")?)?;
    let mut db = cluster.client();
    db.put(b"k", b"")?; // so a leader is there before the clock starts
    println!("| daemon follows | p50 | p99 | max |\n|---|---|---|---|");
    for (id, &addr) in cluster.addrs().iter().enumerate() {
        let stop = AtomicBool::new(false);
        let mut stays = thread::scope(|s| {
            s.spawn(|| {
                let mut daemon = Daemon::new(Tail::new(vec![addr]), CacheClient::new(cache.addr()));
                while !stop.load(Ordering::Relaxed) {
                    // What `leasecache follow` does.
                    if !daemon.step().unwrap_or(false) {
                        thread::sleep(IDLE);
                    }
                }
            });
            let mut client = CacheClient::new(cache.addr());
            let stays = (0..writes)
                .map(|_| {
                    client.set(b"k", b"old")?;
                    db.put(b"k", b"new")?;
                    let written = Instant::now();
                    while matches!(client.get(b"k")?, Lookup::Hit(_)) {}
                    Ok(written.elapsed())
                })
                .collect::<std::io::Result<Vec<_>>>();
            stop.store(true, Ordering::Relaxed);
            stays
        })?;
        stays.sort_unstable();
        let at = |q: f64| stays[((stays.len() - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
        let (p50, p99, max) = (at(0.5), at(0.99), at(1.0));
        println!("| node {id} | {p50:.1} ms | {p99:.1} ms | {max:.1} ms |");
    }
    cache.stop();
    cluster.stop()?;
    Ok(())
}
