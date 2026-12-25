//! `leasecache serve --listen HOST:PORT [--capacity-mb N] [--lease-ms N]
//! [--stale-ms N]`: runs a cache server until killed.

use leasecache::server::{self, Config};
use std::fmt::Display;
use std::net::{SocketAddr, TcpListener};
use std::str::FromStr;
use std::time::Duration;

const USAGE: &str = "usage: leasecache serve --listen HOST:PORT \
    [--capacity-mb N] [--lease-ms N] [--stale-ms N]";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let done = match args.split_first() {
        Some((command, rest)) if command == "serve" => serve(&Flags(rest)),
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
    flags.only(&["--listen", "--capacity-mb", "--lease-ms", "--stale-ms"])?;
    let addr: SocketAddr = flags.need("--listen")?;
    let capacity_mb: usize = flags.get("--capacity-mb")?.unwrap_or(64);
    let cfg = Config {
        capacity: capacity_mb
            .checked_mul(1 << 20)
            .ok_or("--capacity-mb: too large")?,
        lease_time: Duration::from_millis(flags.get("--lease-ms")?.unwrap_or(2_000)),
        stale_time: Duration::from_millis(flags.get("--stale-ms")?.unwrap_or(2_000)),
    };
    let listener = TcpListener::bind(addr).map_err(|e| format!("bind {addr}: {e}"))?;
    let server = server::spawn(&cfg, listener).map_err(|e| e.to_string())?;
    // With port 0 the system picks one, so say which.
    println!("serving on {}", server.addr());
    server.wait();
    Ok(())
}
