//! `herd [--readers N] [--think-ms N] [--pause-ms N] [--secs N] [--rounds N]`:
//! runs the hot-key experiment (see `leasecache::herd`) each way in turn,
//! `rounds` times over so that a slow spell of the machine hits them all, and
//! prints a line for each run.

use leasecache::herd::{self, Load, Way};
use leasecache::local::Cluster;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str, default: u64| -> u64 {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .map_or(default, |v| v.parse().expect("flags take numbers"))
    };
    let load = Load {
        readers: flag("--readers", 64) as usize,
        think: Duration::from_millis(flag("--think-ms", 5)),
        pause: Duration::from_millis(flag("--pause-ms", 50)),
        time: Duration::from_secs(flag("--secs", 3)),
    };
    let cluster = Cluster::start("herd", 10_000).expect("start a cluster");
    println!(
        "{} readers, {:?} between reads, {:?} between writes, {:?} a run",
        load.readers, load.think, load.pause, load.time
    );
    println!("way           reads/s  db reads  writes  db/write  stale  marked  p50 ms  p99 ms");
    for _ in 0..flag("--rounds", 3) {
        for way in [
            Way::Plain,
            Way::Leases,
            Way::StaleAllowed,
            Way::Down,
            Way::Spare,
        ] {
            let r = herd::run(&cluster, way, &load).expect("run");
            let reads = r.took.len();
            let at = |q: f64| r.took[((reads - 1) as f64 * q) as usize].as_secs_f64() * 1e3;
            println!(
                "{:<13} {:>7.0} {:>9} {:>7} {:>9.1} {:>6} {:>7} {:>7.2} {:>7.2}",
                format!("{way:?}"),
                reads as f64 / load.time.as_secs_f64(),
                r.db_reads,
                r.writes,
                r.db_reads as f64 / r.writes as f64,
                r.stale,
                r.marked,
                at(0.5),
                at(0.99),
            );
        }
    }
    cluster.stop().expect("stop the cluster");
}
