//! The store client and the daemon on a real 3-node faultline cluster and a
//! real cache server, all on loopback.

use fl_kv::Op;
use fl_server::tail::Tail;
use leasecache::cache::Lookup;
use leasecache::client::CacheClient;
use leasecache::daemon::Daemon;
use leasecache::local::Cluster;
use leasecache::server::{self, Config, Handle};
use leasecache::store::Store;
use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

fn serve(addr: &str) -> Handle {
    serve_for(addr, Duration::MAX)
}

fn serve_for(addr: &str, max_age: Duration) -> Handle {
    let cfg = Config {
        capacity: 1 << 20,
        lease_time: Duration::from_secs(60),
        stale_time: Duration::from_secs(60),
        max_age,
    };
    server::spawn(&cfg, TcpListener::bind(addr).unwrap()).unwrap()
}

/// A client that doesn't take a slow machine for a dead cache. A store that
/// does reads the database instead, which is right but not what is tested.
fn patient(cache: &Handle) -> CacheClient {
    let mut client = CacheClient::new(cache.addr());
    client.timeout = Duration::from_secs(10);
    client
}

/// Reads come from the cache once they were read, absent keys included, and
/// a write is seen by the next read of any client.
#[test]
fn reads_are_cached_and_writes_are_seen() {
    let cluster = Cluster::start("reads", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let store = || Store::new(cluster.client(), patient(&cache));
    let (mut a, mut b) = (store(), store());
    assert_eq!(a.get(b"k").unwrap(), None);
    // Written behind the cache's back, so the cache is where None is from.
    cluster.client().put(b"k", b"hidden").unwrap();
    assert_eq!(b.get(b"k").unwrap(), None);

    a.put(b"k", b"v1").unwrap();
    assert_eq!(b.get(b"k").unwrap(), Some(b"v1".to_vec()));
    b.put(b"k", b"").unwrap();
    assert_eq!(a.get(b"k").unwrap(), Some(vec![]), "empty isn't absent");
    // One for each value: None, "v1" and "".
    assert_eq!((a.db_reads, b.db_reads), (2, 1));
    cache.stop();
    cluster.stop().unwrap();
}

#[test]
fn malformed_cache_entries_are_read_from_the_database() {
    let cluster = Cluster::start("malformed", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut client = patient(&cache);
    let mut store = Store::new(cluster.client(), patient(&cache));
    store.put(b"k", b"current").unwrap();
    let current = Some(b"current".to_vec());

    let malformed_values: &[&[u8]] = &[&[], &[0, 1], &[2]];
    for malformed in malformed_values {
        client.set(b"k", malformed).unwrap();
        client.set(b"absent", &[0]).unwrap();
        client.set(b"empty", &[1]).unwrap();
        assert_eq!(
            store.get_many(&[b"absent", b"k", b"empty"]).unwrap(),
            [None, current.clone(), Some(vec![])]
        );
        assert_eq!(store.get(b"k").unwrap(), current);
        assert_eq!(
            store.get_maybe_stale(b"k").unwrap(),
            (current.clone(), false)
        );

        client.delete(vec![b"k".to_vec()]).unwrap();
        assert!(matches!(client.get(b"k").unwrap(), Lookup::Miss(_)));
        assert_eq!(
            store.get_maybe_stale(b"k").unwrap(),
            (current.clone(), false)
        );
    }
    assert_eq!(store.db_reads, 4 * malformed_values.len() as u64);

    // Only the leased miss may be filled, even alongside an invalid hit.
    client.set(b"k", &[2]).unwrap();
    assert_eq!(
        store.get_many(&[b"missing", b"k", b"empty"]).unwrap(),
        [None, current, Some(vec![])]
    );
    assert_eq!(store.db_reads, 4 * malformed_values.len() as u64 + 2);
    assert_eq!(client.get(b"missing").unwrap(), Lookup::Hit(vec![0]));
    assert_eq!(client.get(b"k").unwrap(), Lookup::Hit(vec![2]));
    cache.stop();
    cluster.stop().unwrap();
}

#[test]
fn cached_absence_and_empty_values_are_distinct_even_when_stale() {
    let cluster = Cluster::start("empty", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut client = patient(&cache);
    let mut store = Store::new(cluster.client(), patient(&cache));
    store.put(b"k", b"current").unwrap();

    for (encoded, value) in [([0], None), ([1], Some(vec![]))] {
        client.set(b"k", &encoded).unwrap();
        assert_eq!(store.get(b"k").unwrap(), value);
        client.delete(vec![b"k".to_vec()]).unwrap();
        assert!(matches!(client.get(b"k").unwrap(), Lookup::Miss(_)));
        assert_eq!(store.get_maybe_stale(b"k").unwrap(), (value, true));
    }
    assert_eq!(store.db_reads, 0);
    cache.stop();
    cluster.stop().unwrap();
}

/// Hits, misses, an absent key and one asked for twice, in one read. Each is
/// fetched once and then cached, and with the cache gone it still answers.
#[test]
fn a_read_of_many_keys_fetches_each_miss_once() {
    let cluster = Cluster::start("many", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), patient(&cache));
    for key in [b"a", b"b", b"c"] {
        store.put(key, key).unwrap();
    }
    store.get(b"b").unwrap();
    let value = |v: &[u8]| Some(v.to_vec());
    let keys: [&[u8]; 5] = [b"c", b"b", b"none", b"a", b"c"];
    let values = [value(b"c"), value(b"b"), None, value(b"a"), value(b"c")];
    assert_eq!(store.get_many(&keys).unwrap(), values);
    assert_eq!(store.db_reads, 1 + 3);
    assert_eq!(store.get_many(&keys).unwrap(), values);
    assert_eq!(store.db_reads, 1 + 3, "all cached");
    cache.stop();
    assert_eq!(store.get_many(&keys).unwrap(), values);
    assert_eq!(store.db_reads, 1 + 3 + 5);
    cluster.stop().unwrap();
}

/// Values that are too big for one answer of the database are read one at a
/// time, and cached all the same.
#[test]
fn a_page_too_big_for_one_answer_is_still_read() {
    let cluster = Cluster::start("bigpage", 10_000).unwrap();
    let cfg = Config {
        capacity: 8 << 20,
        lease_time: Duration::from_secs(60),
        stale_time: Duration::from_secs(60),
        max_age: Duration::MAX,
    };
    let cache = server::spawn(&cfg, TcpListener::bind("127.0.0.1:0").unwrap()).unwrap();
    let mut store = Store::new(cluster.client(), patient(&cache));
    let keys: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
    let value = vec![7; 1_000_000]; // five of them are over 4 MiB
    for key in keys {
        store.put(key, &value).unwrap();
    }
    let page = vec![Some(value); 5];
    assert_eq!(store.get_many(&keys).unwrap(), page);
    assert_eq!(store.get_many(&keys).unwrap(), page);
    assert_eq!(store.db_reads, 5, "all cached");
    cache.stop();
    cluster.stop().unwrap();
}

/// While someone else is slow to fill one key, the rest are filled for
/// everyone, even those that come after it.
#[test]
fn a_read_of_many_keys_fills_what_it_owes_before_it_waits() {
    let cluster = Cluster::start("owes", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut other = patient(&cache);
    let Lookup::Miss(token) = other.get(b"slow").unwrap() else {
        panic!("the cache is empty");
    };
    std::thread::scope(|s| {
        let read = s.spawn(|| {
            let mut store = Store::new(cluster.client(), patient(&cache));
            store.patience = Duration::from_secs(60);
            store.get_many(&[b"slow", b"owed"]).unwrap()
        });
        let give_up = Instant::now() + Duration::from_secs(20);
        while other.stats().unwrap().fills == 0 {
            assert!(Instant::now() < give_up, "it waits and owes a fill");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(!read.is_finished());
        assert!(other.fill(b"slow", token, &[1, b'v']).unwrap());
        assert_eq!(read.join().unwrap(), [Some(b"v".to_vec()), None]);
    });
    cache.stop();
    cluster.stop().unwrap();
}

/// A deleted key reads as absent at once, and that is cached too.
#[test]
fn a_delete_is_seen() {
    let cluster = Cluster::start("delete", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let store = || Store::new(cluster.client(), patient(&cache));
    let (mut a, mut b) = (store(), store());
    a.put(b"k", b"v").unwrap();
    assert_eq!(b.get(b"k").unwrap(), Some(b"v".to_vec()));
    a.delete(b"k").unwrap();
    assert_eq!(b.get(b"k").unwrap(), None);
    assert_eq!(a.get(b"k").unwrap(), None);
    assert_eq!((a.db_reads, b.db_reads), (0, 2));
    cache.stop();
    cluster.stop().unwrap();
}

/// A cas that expects a stale cached value fails, and the next read then gets
/// the current one, without a daemon. Otherwise a retry loop would never end.
#[test]
fn a_failed_cas_removes_the_stale_value_it_came_from() {
    let cluster = Cluster::start("cas", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), patient(&cache));
    assert!(store.cas(b"k", None, Some(b"v1")).unwrap(), "creates");
    assert_eq!(store.get(b"k").unwrap(), Some(b"v1".to_vec()));
    cluster.client().put(b"k", b"v2").unwrap(); // and no delete
    let stale = store.get(b"k").unwrap();
    assert_eq!(stale, Some(b"v1".to_vec()));

    assert!(!store.cas(b"k", stale.as_deref(), Some(b"v3")).unwrap());
    let current = store.get(b"k").unwrap();
    assert_eq!(current, Some(b"v2".to_vec()));
    assert!(store.cas(b"k", current.as_deref(), Some(b"v3")).unwrap());
    assert_eq!(store.get(b"k").unwrap(), Some(b"v3".to_vec()));
    assert!(store.cas(b"k", Some(b"v3"), None).unwrap(), "deletes");
    assert_eq!(store.get(b"k").unwrap(), None);
    cache.stop();
    cluster.stop().unwrap();
}

/// The daemon covers a dead writer's delete and cas as it does its put.
#[test]
fn the_daemon_follows_every_kind_of_write() {
    let cluster = Cluster::start("kinds", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut client = patient(&cache);
    let mut daemon = Daemon::new(Tail::new(cluster.addrs().to_vec()), patient(&cache));
    let cas = Op::Cas {
        key: b"k".to_vec(),
        expect: None,
        new: Some(b"v".to_vec()),
    };
    for write in [cas, Op::Delete(b"k".to_vec())] {
        client.set(b"k", b"old").unwrap();
        cluster.client().call(write).unwrap();
        step_until_deleted(&mut daemon, &mut client, b"k");
        while daemon.step().unwrap() {} // nothing left for the next round
    }
    cache.stop();
    cluster.stop().unwrap();
}

/// A client that took the lease and died holds the others up for only as
/// long as their patience lasts, or not at all if they take a stale value.
#[test]
fn a_dead_lease_holder_is_waited_for_only_so_long() {
    let cluster = Cluster::start("holder", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), patient(&cache));
    store.patience = Duration::from_millis(50);
    store.put(b"k", b"old").unwrap();
    store.get(b"k").unwrap();
    store.put(b"k", b"new").unwrap();
    let mut dead = CacheClient::new(cache.addr());
    assert!(matches!(dead.get(b"k").unwrap(), Lookup::Miss(_)));

    let stale = store.get_maybe_stale(b"k").unwrap();
    assert_eq!(stale, (Some(b"old".to_vec()), true));
    assert_eq!(store.db_reads, 1);
    assert_eq!(store.get(b"k").unwrap(), Some(b"new".to_vec()));
    assert_eq!(store.db_reads, 2, "it ran out of patience");
    assert!(matches!(dead.get(b"k").unwrap(), Lookup::Wait(_)));
    cache.stop();
    cluster.stop().unwrap();
}

/// With the cache gone, everything still works.
#[test]
fn the_cache_can_be_down() {
    let cluster = Cluster::start("down", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut store = Store::new(cluster.client(), CacheClient::new(cache.addr()));
    store.put(b"k", b"v1").unwrap();
    store.get(b"k").unwrap();
    cache.stop();
    store.put(b"k", b"v2").unwrap();
    assert_eq!(store.get(b"k").unwrap(), Some(b"v2".to_vec()));
    let maybe_stale = store.get_maybe_stale(b"k").unwrap();
    assert_eq!(maybe_stale, (Some(b"v2".to_vec()), false));
    cluster.stop().unwrap();
}

/// With the cache gone, one read of the database serves every store that has
/// the spare, and the next read after a write sees it.
#[test]
fn a_spare_takes_over_while_the_cache_is_down() {
    let cluster = Cluster::start("spare", 10_000).unwrap();
    let (cache, spare) = (serve("127.0.0.1:0"), serve("127.0.0.1:0"));
    let store = || {
        let cache = CacheClient::new(cache.addr());
        Store::new(cluster.client(), cache).with_spare(patient(&spare))
    };
    let (mut a, mut b) = (store(), store());
    a.put(b"k", b"v1").unwrap();
    a.get(b"k").unwrap();
    assert!(matches!(
        patient(&spare).get(b"k").unwrap(),
        Lookup::Miss(_)
    ));
    patient(&spare).flush().unwrap();

    cache.stop();
    a.put(b"k", b"v2").unwrap();
    a.put(b"l", b"v").unwrap();
    let page = [&b"k"[..], b"l"];
    let expected = [Some(b"v2".to_vec()), Some(b"v".to_vec())];
    assert_eq!(a.get_many(&page).unwrap(), expected);
    assert_eq!(b.get_many(&page).unwrap(), expected);
    assert_eq!(b.get(b"k").unwrap(), expected[0]);
    assert_eq!((a.db_reads, b.db_reads), (3, 0));

    b.put(b"k", b"v3").unwrap();
    assert_eq!(a.get(b"k").unwrap(), Some(b"v3".to_vec()));
    assert_eq!(b.get(b"k").unwrap(), Some(b"v3".to_vec()));
    assert_eq!((a.db_reads, b.db_reads), (4, 0));
    spare.stop();
    cluster.stop().unwrap();
}

/// One store can't reach the cache and uses the spare. Another can, so its
/// write isn't deleted from the spare. The first sees it once what it had
/// cached there is too old.
#[test]
fn stores_that_disagree_do_so_for_max_age_at_most() {
    let max_age = Duration::from_millis(300);
    let cluster = Cluster::start("disagree", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let spare = serve_for("127.0.0.1:0", max_age);
    let gone = TcpListener::bind("127.0.0.1:0").unwrap();
    let cut_off = CacheClient::new(gone.local_addr().unwrap());
    let mut cut_off = Store::new(cluster.client(), cut_off).with_spare(patient(&spare));
    let mut other = Store::new(cluster.client(), patient(&cache)).with_spare(patient(&spare));
    other.put(b"k", b"v1").unwrap();
    assert_eq!(cut_off.get(b"k").unwrap(), Some(b"v1".to_vec()));
    let cached = Instant::now();
    other.put(b"k", b"v2").unwrap();
    thread::sleep(max_age.saturating_sub(cached.elapsed()));
    assert_eq!(cut_off.get(b"k").unwrap(), Some(b"v2".to_vec()));
    assert_eq!(cut_off.db_reads, 2, "one read per max age");
    cache.stop();
    spare.stop();
    cluster.stop().unwrap();
}

/// A cache that takes connections and never answers. Only the first read waits
/// for it, but every write still tries to delete.
#[test]
fn a_hung_cache_is_left_alone_for_a_while() {
    let cluster = Cluster::start("hung", 10_000).unwrap();
    let hung = TcpListener::bind("127.0.0.1:0").unwrap();
    hung.set_nonblocking(true).unwrap();
    // A client connects again after each timeout, so this counts its tries.
    let tries = || std::iter::from_fn(|| hung.accept().ok()).count();
    let cache = CacheClient::new(hung.local_addr().unwrap());
    let mut store = Store::new(cluster.client(), cache);
    store.retry = Duration::from_secs(60);
    for _ in 0..5 {
        assert_eq!(store.get(b"k").unwrap(), None);
        assert_eq!(store.get_maybe_stale(b"k").unwrap(), (None, false));
    }
    assert_eq!(tries(), 1);
    store.put(b"k", b"v").unwrap();
    store.put(b"k", b"w").unwrap();
    assert_eq!(tries(), 2);

    store.retry = Duration::ZERO;
    assert_eq!(store.get(b"k").unwrap(), Some(b"w".to_vec()));
    assert_eq!(tries(), 1, "asked again once the time is over");
    cluster.stop().unwrap();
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
    let cluster = Cluster::start("daemon", 10_000).unwrap();
    let cache = serve("127.0.0.1:0");
    let addr = cache.addr();
    let mut client = CacheClient::new(addr);
    let mut daemon = Daemon::new(Tail::new(cluster.addrs().to_vec()), CacheClient::new(addr));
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
    cluster.stop().unwrap();
}

/// With the start of the log gone, a key could have been written without the
/// daemon knowing: one that no log entry names goes too.
#[test]
fn the_daemon_flushes_when_the_log_was_compacted() {
    let cluster = Cluster::start("compacted", 5).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut db = cluster.client();
    for i in 0..50u8 {
        db.put(b"written", &[i]).unwrap();
    }
    let mut client = CacheClient::new(cache.addr());
    client.set(b"other", b"v").unwrap();
    let tail = Tail::new(cluster.addrs().to_vec());
    let mut daemon = Daemon::new(tail, CacheClient::new(cache.addr()));
    step_until_deleted(&mut daemon, &mut client, b"other");
    cache.stop();
    cluster.stop().unwrap();
}

/// A daemon that is replaced doesn't cost the cache its values, though the
/// start of the log is gone. The new one still deletes what was written while
/// no daemon ran.
#[test]
fn a_new_daemon_goes_on_where_the_last_one_stopped() {
    let cluster = Cluster::start("resume", 50).unwrap();
    let cache = serve("127.0.0.1:0");
    let mut db = cluster.client();
    for i in 0..60u8 {
        db.put(b"written", &[i]).unwrap();
    }
    let mut client = patient(&cache);
    let daemon = || Daemon::new(Tail::new(cluster.addrs().to_vec()), patient(&cache));
    let mut first = daemon();
    let give_up = Instant::now() + Duration::from_secs(10);
    // The 60 writes, and at least the entry that opened their session.
    while client.followed().unwrap() < 61 {
        assert!(Instant::now() < give_up, "never caught up");
        let _ = first.step(); // a node may not know a leader yet
    }
    drop(first);
    client.set(b"other", b"v").unwrap();
    client.set(b"k", b"old").unwrap();
    db.put(b"k", b"new").unwrap();

    step_until_deleted(&mut daemon(), &mut client, b"k");
    assert_eq!(client.get(b"other").unwrap(), Lookup::Hit(b"v".to_vec()));
    cache.stop();
    cluster.stop().unwrap();
}
