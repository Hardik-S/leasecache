//! The cache server and its client, on real sockets.

use leasecache::cache::{Lookup, Stats};
use leasecache::client::CacheClient;
use leasecache::server::{self, Config, Handle};
use std::net::TcpListener;
use std::time::Duration;

const CONFIG: Config = Config {
    capacity: 1 << 20,
    lease_time: Duration::from_secs(10),
    stale_time: Duration::from_secs(10),
    max_age: Duration::MAX,
};

fn serve(addr: &str) -> Handle {
    server::spawn(&CONFIG, TcpListener::bind(addr).unwrap()).unwrap()
}

/// Two clients through a miss, a delete and a fill: each sees what the other
/// did, and the lease rules hold across connections.
#[test]
fn clients_share_leases_and_values() {
    let server = serve("127.0.0.1:0");
    let mut a = CacheClient::new(server.addr());
    let mut b = CacheClient::new(server.addr());
    let Lookup::Miss(old) = a.get(b"k").unwrap() else {
        panic!("the cache is empty");
    };
    assert_eq!(b.get(b"k").unwrap(), Lookup::Wait(None));
    b.delete(vec![b"other".to_vec(), b"k".to_vec()]).unwrap();
    assert!(!a.fill(b"k", old, b"v1").unwrap());
    let Lookup::Miss(token) = b.get(b"k").unwrap() else {
        panic!("the lease was voided");
    };
    assert!(b.fill(b"k", token, b"v2").unwrap());
    assert_eq!(a.get(b"k").unwrap(), Lookup::Hit(b"v2".to_vec()));

    a.delete(vec![b"k".to_vec()]).unwrap();
    assert!(matches!(a.get(b"k").unwrap(), Lookup::Miss(_)));
    assert_eq!(b.get(b"k").unwrap(), Lookup::Wait(Some(b"v2".to_vec())));
    a.set(b"k", b"v3").unwrap();
    a.flush().unwrap();
    assert!(matches!(b.get(b"k").unwrap(), Lookup::Miss(_)));
    let everyones = Stats {
        hits: 1,
        misses: 4,
        waits: 1,
        stale: 1,
        fills: 1,
        refused: 1,
        evictions: 0,
    };
    assert_eq!(a.stats().unwrap(), everyones);
    server.stop();
}

/// A client gets an error while the server is down and reconnects once it is
/// back, but a lease from before the restart is worth nothing.
#[test]
fn a_restart_voids_leases_and_clients_reconnect() {
    let server = serve("127.0.0.1:0");
    let addr = server.addr();
    let mut c = CacheClient::new(addr);
    let Lookup::Miss(old) = c.get(b"k").unwrap() else {
        panic!("the cache is empty");
    };
    server.stop();
    assert!(c.get(b"k").is_err(), "hung up on");
    assert!(c.get(b"k").is_err(), "nobody listens");

    let server = serve(&addr.to_string());
    let Lookup::Miss(new) = c.get(b"k").unwrap() else {
        panic!("it came back empty");
    };
    assert!(!c.fill(b"k", old, b"old").unwrap());
    assert!(c.fill(b"k", new, b"new").unwrap());
    server.stop();
}

/// Each key is answered as if it had been asked for alone.
#[test]
fn a_get_of_many_answers_each_key_in_order() {
    let server = serve("127.0.0.1:0");
    let mut a = CacheClient::new(server.addr());
    let mut b = CacheClient::new(server.addr());
    let many = |keys: &[&str]| keys.iter().map(|k| k.as_bytes().to_vec()).collect();
    a.set(b"hit", b"v").unwrap();
    assert!(matches!(a.get(b"taken").unwrap(), Lookup::Miss(_)));
    let found = b.get_many(many(&["miss", "hit", "taken", "miss"])).unwrap();
    let [Lookup::Miss(token), rest @ ..] = &found[..] else {
        panic!("{found:?}");
    };
    let hit = Lookup::Hit(b"v".to_vec());
    assert_eq!(rest, [hit, Lookup::Wait(None), Lookup::Wait(None)]);
    assert!(b.fill(b"miss", *token, b"new").unwrap(), "a real lease");
    assert_eq!(b.get_many(vec![]).unwrap(), []);
    server.stop();
}

/// One request fills many keys, and each lease in it counts for itself.
#[test]
fn a_fill_of_many_takes_or_refuses_each_key() {
    let server = serve("127.0.0.1:0");
    let mut c = CacheClient::new(server.addr());
    let keys = [b"a", b"b", b"c"].map(|k| k.to_vec());
    let found = c.get_many(keys.to_vec()).unwrap();
    c.delete(vec![b"b".to_vec()]).unwrap(); // takes its lease back
    let fills = keys.iter().zip(&found).map(|(key, lookup)| match lookup {
        Lookup::Miss(token) => (key.clone(), *token, b"v".to_vec()),
        other => panic!("{other:?}"),
    });
    assert_eq!(c.fill_many(fills.collect()).unwrap(), [true, false, true]);
    assert_eq!(c.get(b"a").unwrap(), Lookup::Hit(b"v".to_vec()));
    assert!(matches!(c.get(b"b").unwrap(), Lookup::Miss(_)));
    assert_eq!(c.fill_many(vec![]).unwrap(), []);
    server.stop();
}

/// The cache keeps the furthest index any daemon got to, for as long as it
/// keeps its values: a flush leaves it, a restart doesn't.
#[test]
fn the_cache_remembers_how_far_the_log_was_followed() {
    let server = serve("127.0.0.1:0");
    let addr = server.addr();
    let mut c = CacheClient::new(addr);
    assert_eq!(c.followed().unwrap(), 0);
    c.set(b"k", b"v").unwrap();
    c.follow(7, vec![b"k".to_vec()]).unwrap();
    assert!(!matches!(c.get(b"k").unwrap(), Lookup::Hit(_)));
    c.follow(5, vec![]).unwrap(); // a second daemon, behind the first
    c.flush().unwrap();
    assert_eq!(c.followed().unwrap(), 7);
    server.stop();
    assert!(c.followed().is_err());
    let server = serve(&addr.to_string());
    assert_eq!(c.followed().unwrap(), 0);
    server.stop();
}
