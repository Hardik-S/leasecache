//! The `leasecache` binary, run as a process.

use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use leasecache::local::Cluster;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// Killed when dropped, so a failed test leaves nothing running.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn command(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_leasecache"));
    command.args(args);
    command
}

/// A cache server on `addr`. With port 0, the system picks one.
fn serve(addr: &str, extra: &[&str]) -> (Running, SocketAddr) {
    let mut server = command(&["serve", "--listen", addr, "--lease-ms", "60000"])
        .args(extra)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let stdout = server.stdout.take().unwrap();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    let addr = line.trim().strip_prefix("serving on ").unwrap();
    (Running(server), addr.parse().unwrap())
}

#[test]
fn serve_runs_a_cache_and_stats_reads_its_counts() {
    let (_server, addr) = serve("127.0.0.1:0", &[]);
    let mut client = CacheClient::new(addr);
    let Lookup::Miss(token) = client.get(b"k").unwrap() else {
        panic!("the cache is empty");
    };
    assert!(client.fill(b"k", token, b"v").unwrap());
    assert_eq!(client.get(b"k").unwrap(), Lookup::Hit(b"v".to_vec()));

    let output = command(&["stats", "--cache", &addr.to_string()])
        .output()
        .unwrap();
    let counts = String::from_utf8(output.stdout).unwrap();
    let expected = "hits 1\nmisses 1\nwaits 0\nstale 0\nfills 1\nrefused 0\nevictions 0\n";
    assert_eq!(counts, expected);
}

#[test]
fn serve_drops_values_over_the_max_age() {
    let (_server, addr) = serve("127.0.0.1:0", &["--max-age-ms", "20"]);
    let mut client = CacheClient::new(addr);
    client.set(b"k", b"v").unwrap();
    thread::sleep(Duration::from_millis(20));
    assert!(matches!(client.get(b"k").unwrap(), Lookup::Miss(_)));
}

/// Each of these says what is wrong, rather than run with a default.
#[test]
fn bad_flags_are_refused() {
    let listen = ["serve", "--listen", "127.0.0.1:0"];
    for (extra, complaint) in [
        (&["--lease-sm", "5"][..], "unknown flag --lease-sm"),
        (&["--lease-ms"], "--lease-ms needs a value"),
        (&["--lease-ms", "soon"], "--lease-ms: invalid digit"),
    ] {
        let output = command(&[&listen, extra].concat()).output().unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains(complaint), "{error}");
    }
    let output = command(&["serve"]).output().unwrap();
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("missing --listen"), "{error}");
}

/// The daemon starts while the cache is down, says so once, and deletes what
/// is written after the cache comes up.
#[test]
fn follow_deletes_what_was_written() {
    let cluster = Cluster::start("follow", 10_000).unwrap();
    let mut db = cluster.client();
    let (server, addr) = serve("127.0.0.1:0", &[]);
    drop(server);
    let nodes: Vec<String> = cluster.addrs().iter().map(SocketAddr::to_string).collect();
    let (nodes, cache) = (nodes.join(","), addr.to_string());
    let args = ["follow", "--db", &nodes, "--cache", &cache];
    let mut daemon = command(&args).stderr(Stdio::piped()).spawn().unwrap();
    let mut log = BufReader::new(daemon.stderr.take().unwrap()).lines();
    let _daemon = Running(daemon);
    let failed = log.next().unwrap().unwrap();
    assert!(failed.ends_with("trying again"), "{failed}");

    let (_server, _) = serve(&cache, &[]);
    let mut client = CacheClient::new(addr);
    assert_eq!(log.next().unwrap().unwrap(), "leasecache: following again");
    client.set(b"k", b"old").unwrap();
    db.put(b"k", b"new").unwrap();
    let give_up = Instant::now() + Duration::from_secs(10);
    while matches!(client.get(b"k").unwrap(), Lookup::Hit(_)) {
        assert!(Instant::now() < give_up, "still cached");
        thread::sleep(Duration::from_millis(5));
    }
    cluster.stop().unwrap();
}
