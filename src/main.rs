//! `leasecache serve --listen HOST:PORT [--capacity-mb N] [--lease-ms N]
//! [--stale-ms N] [--max-age-ms N]`: runs a cache server until killed.
//!
//! `leasecache follow --db HOST:PORT,HOST:PORT,... --cache HOST:PORT`: runs
//! the invalidation daemon until killed, on the log of the faultline cluster
//! that `--db` lists.
//!
//! `leasecache stats --cache HOST:PORT`: prints what that server has done
//! since it started.

use fl_server::tail::Tail;
use leasecache::client::CacheClient;
use leasecache::daemon::{Daemon, IDLE};
use leasecache::server::{self, Config};
use std::fmt::Display;
use std::net::{SocketAddr, TcpListener};
use std::str::FromStr;
use std::thread;
use std::time::Duration;

const USAGE: &str = "usage: leasecache serve --listen HOST:PORT \
    [--capacity-mb N] [--lease-ms N] [--stale-ms N] [--max-age-ms N]
       leasecache follow --db HOST:PORT,HOST:PORT,... --cache HOST:PORT
       leasecache stats --cache HOST:PORT";

/// How long the daemon waits after an error, so a cache or a database that is down
/// isn't asked in a tight loop.
const RETRY: Duration = Duration::from_millis(100);

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let done = match args.split_first() {
        Some((command, rest)) if command == "serve" => serve(&Flags(rest)),
        Some((command, rest)) if command == "follow" => follow(&Flags(rest)),
        Some((command, rest)) if command == "stats" => stats(&Flags(rest)),
        _ => Err(USAGE.to_string()),
    };
    if let Err(e) = done {
        eprintln!("leasecache: {e}");
        std::process::exit(1);
    }
}

/// The `--name value` pairs after the command.
struct Flags<'a>(&'a [String]);

impl Flags<'_> {
    /// Refuses a misspelled flag, which would otherwise be a default that
    /// nobody asked for.
    fn only(&self, known: &[&str]) -> Result<(), String> {
        for pair in self.0.chunks(2) {
            if !known.contains(&pair[0].as_str()) {
                return Err(format!("unknown flag {}\n{USAGE}", pair[0]));
            }
            if pair.len() == 1 {
                return Err(format!("{} needs a value", pair[0]));
            }
        }
        Ok(())
    }

    fn get<T: FromStr<Err: Display>>(&self, name: &str) -> Result<Option<T>, String> {
        let pair = self.0.chunks(2).find(|pair| pair[0] == name);
        pair.map(|pair| pair[1].parse().map_err(|e| format!("{name}: {e}")))
            .transpose()
    }

    fn need<T: FromStr<Err: Display>>(&self, name: &str) -> Result<T, String> {
        self.get(name)?.ok_or(format!("missing {name}\n{USAGE}"))
    }
}

fn serve(flags: &Flags) -> Result<(), String> {
    flags.only(&[
        "--listen",
        "--capacity-mb",
        "--lease-ms",
        "--stale-ms",
        "--max-age-ms",
    ])?;
    let addr: SocketAddr = flags.need("--listen")?;
    let capacity_mb: usize = flags.get("--capacity-mb")?.unwrap_or(64);
    let cfg = Config {
        capacity: capacity_mb
            .checked_mul(1 << 20)
            .ok_or("--capacity-mb: too large")?,
        lease_time: Duration::from_millis(flags.get("--lease-ms")?.unwrap_or(2_000)),
        stale_time: Duration::from_millis(flags.get("--stale-ms")?.unwrap_or(2_000)),
        max_age: flags
            .get("--max-age-ms")?
            .map_or(Duration::MAX, Duration::from_millis),
    };
    let listener = TcpListener::bind(addr).map_err(|e| format!("bind {addr}: {e}"))?;
    let server = server::spawn(&cfg, listener).map_err(|e| e.to_string())?;
    // With port 0 the system picks one, so say which.
    println!("serving on {}", server.addr());
    server.wait();
    Ok(())
}

fn follow(flags: &Flags) -> Result<(), String> {
    flags.only(&["--db", "--cache"])?;
    let db = flags
        .need::<String>("--db")?
        .split(',')
        .map(|addr| addr.parse().map_err(|e| format!("--db {addr}: {e}")))
        .collect::<Result<Vec<SocketAddr>, _>>()?;
    let cache = CacheClient::new(flags.need("--cache")?);
    let mut daemon = Daemon::new(Tail::new(db), cache);
    let mut failing = false;
    loop {
        let step = daemon.step();
        // Once per outage, not once per try.
        match &step {
            Err(e) if !failing => eprintln!("leasecache: {e}; trying again"),
            Ok(_) if failing => eprintln!("leasecache: following again"),
            _ => {}
        }
        failing = step.is_err();
        match step {
            Ok(true) => {}
            Ok(false) => thread::sleep(IDLE),
            Err(_) => thread::sleep(RETRY),
        }
    }
}

fn stats(flags: &Flags) -> Result<(), String> {
    flags.only(&["--cache"])?;
    let addr: SocketAddr = flags.need("--cache")?;
    let stats = CacheClient::new(addr)
        .stats()
        .map_err(|e| format!("{addr}: {e}"))?;
    for (name, count) in [
        ("hits", stats.hits),
        ("misses", stats.misses),
        ("waits", stats.waits),
        ("stale", stats.stale),
        ("fills", stats.fills),
        ("refused", stats.refused),
        ("evictions", stats.evictions),
    ] {
        println!("{name} {count}");
    }
    Ok(())
}
