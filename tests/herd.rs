//! A short run of the hot-key experiment, for what must hold on any machine.

use leasecache::herd::{Load, Way, run};
use leasecache::local::Cluster;
use std::time::Duration;

/// With leases the database is read at most once per value, and no value is
/// stale unless it says so. Plain sets go well over that, or this run isn't
/// a herd and shows nothing.
#[test]
fn leases_stop_the_herd() {
    let cluster = Cluster::start("herd-test", 10_000).unwrap();
    let load = Load {
        readers: 16,
        think: Duration::from_millis(2),
        pause: Duration::from_millis(20),
        time: Duration::from_secs(1),
    };
    for way in [Way::Leases, Way::StaleAllowed] {
        let r = run(&cluster, way, &load).unwrap();
        // The first value was there before the first of these writes.
        assert!(r.db_reads <= r.writes + 1, "{way:?}: {}", r.db_reads);
        assert_eq!(r.stale, 0, "{way:?}");
        assert!(!r.took.is_empty());
        assert_eq!(r.marked > 0, way == Way::StaleAllowed, "{way:?}");
    }
    // Down, one read per value, and one each time the spare drops one that is
    // too old.
    let spare = run(&cluster, Way::Spare, &load).unwrap();
    assert!(spare.db_reads <= spare.writes + 3, "{}", spare.db_reads);
    assert_eq!(spare.stale, 0);
    let down = run(&cluster, Way::Down, &load).unwrap();
    assert!(down.db_reads > 10 * spare.db_reads, "{}", down.db_reads);
    let plain = run(&cluster, Way::Plain, &load).unwrap();
    assert!(plain.db_reads > 2 * plain.writes, "{}", plain.db_reads);
    cluster.stop().unwrap();
}
