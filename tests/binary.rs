//! The `leasecache` binary, run as a process.

use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};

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

/// A cache server on a port the system picks.
fn serve() -> (Running, SocketAddr) {
    let mut server = command(&["serve", "--listen", "127.0.0.1:0", "--lease-ms", "60000"])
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
fn serve_runs_a_cache() {
    let (_server, addr) = serve();
    let mut client = CacheClient::new(addr);
    let Lookup::Miss(token) = client.get(b"k").unwrap() else {
        panic!("the cache is empty");
    };
    assert!(client.fill(b"k", token, b"v").unwrap());
    assert_eq!(client.get(b"k").unwrap(), Lookup::Hit(b"v".to_vec()));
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
