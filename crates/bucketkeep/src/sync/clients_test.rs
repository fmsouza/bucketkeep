use std::sync::Arc;

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{
    CompactOptions, EncryptionKey, MemoryStateStore, PutOptions, Replica, ReplicaOptions,
};
use crate::testing::Fault;
use crate::time::FixedClock;

const T0: u64 = 1_764_400_000_000;
const HOUR: u64 = 3_600_000;

struct Net {
    server: Server,
    clock: Arc<FixedClock>,
}

fn net() -> Net {
    let clock = Arc::new(FixedClock::new(T0));
    let server = Server::new(clock.clone());
    server.add_credentials("ak", "sk");
    server.create_bucket("bkt");
    Net { server, clock }
}

fn info(name: &str) -> ClientInfo {
    ClientInfo {
        name: name.into(),
        platform: "ios".into(),
        app_version: "1.2.3".into(),
    }
}

fn named(name: &str) -> ReplicaOptions {
    ReplicaOptions {
        client_info: Some(info(name)),
        ..ReplicaOptions::default()
    }
}

fn open_with(net: &Net, id: &str, opts: ReplicaOptions) -> Replica<Server, MemoryStateStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        opts,
        MemoryStateStore::new(),
    )
    .unwrap()
}

fn record_keys(net: &Net) -> Vec<String> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(".bucketkeep/clients/"))
        .collect()
}

fn find(records: &[ClientRecord], id: &str) -> ClientRecord {
    records
        .iter()
        .find(|r| r.id.as_str() == id)
        .unwrap()
        .clone()
}

#[test]
fn shows_each_replicas_name_and_last_seen_when_both_have_synced() {
    // Arrange
    let net = net();
    let mut ipad = open_with(&net, "ipad", named("iPad"));
    let mut mac = open_with(&net, "mac", named("MacBook"));
    ipad.put("a.txt", b"1", PutOptions::default()).unwrap();
    ipad.sync().unwrap();
    net.clock.set(T0 + 2 * HOUR);
    mac.put("b.txt", b"2", PutOptions::default()).unwrap();
    mac.sync().unwrap();
    // Act
    let seen = ipad.clients().unwrap();
    // Assert
    assert_eq!(seen.len(), 2);
    let ipad_rec = find(&seen, "ipad");
    assert_eq!(ipad_rec.info, info("iPad"));
    assert!(ipad_rec.last_seen_ms >= T0 && ipad_rec.last_seen_ms < T0 + HOUR);
    let mac_rec = find(&seen, "mac");
    assert_eq!(mac_rec.info.name, "MacBook");
    assert!(mac_rec.last_seen_ms >= T0 + 2 * HOUR && mac_rec.last_seen_ms < T0 + 3 * HOUR);
}

#[test]
fn stamps_server_time_when_the_record_is_written() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let server_now = a.s3().server_time_ms().unwrap();
    // Act
    let seen = a.clients().unwrap();
    // Assert
    assert!(find(&seen, "a").last_seen_ms.abs_diff(server_now) < 1_000);
}

#[test]
fn stamps_server_time_when_the_local_clock_runs_days_ahead() {
    // Arrange
    let net = net();
    let skewed = Arc::new(FixedClock::new(T0 + 3 * 24 * HOUR));
    let config = Config::new(
        "a",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let mut a = Replica::open(
        S3Client::with_clock(config, net.server.clone(), skewed),
        named("A"),
        MemoryStateStore::new(),
    )
    .unwrap();
    // Act
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Assert
    let seen = a.clients().unwrap();
    assert!(find(&seen, "a").last_seen_ms.abs_diff(T0) < HOUR);
}

#[test]
fn succeeds_and_retries_when_the_record_write_fails() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    for _ in 0..4 {
        net.server.fail_next(
            |r| r.method == Method::Put && r.url.path.contains("/clients/"),
            Fault::Status(500, "InternalError"),
        );
    }
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    // Act
    let first = a.sync();
    let missing = record_keys(&net).len();
    a.sync().unwrap();
    // Assert
    assert_eq!(first.unwrap().pushed, 1);
    assert_eq!(missing, 0);
    assert_eq!(record_keys(&net).len(), 1);
}

#[test]
fn writes_nothing_when_client_info_is_unset() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    // Act
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Assert
    assert!(record_keys(&net).is_empty());
    assert!(a.clients().unwrap().is_empty());
}

#[test]
fn refreshes_last_seen_when_a_push_pushed_something() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    net.clock.set(T0 + HOUR);
    a.put("a.txt", b"2", PutOptions::default()).unwrap();
    // Act
    a.sync().unwrap();
    // Assert
    assert!(find(&a.clients().unwrap(), "a").last_seen_ms >= T0 + HOUR);
}

#[test]
fn skips_the_write_when_nothing_was_pushed_and_the_info_is_unchanged() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    net.clock.set(T0 + HOUR);
    net.server.clear_requests();
    // Act
    a.sync().unwrap();
    // Assert
    let record_puts = net
        .server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Put && r.path.contains("/clients/"))
        .count();
    assert_eq!(record_puts, 0);
    assert!(find(&a.clients().unwrap(), "a").last_seen_ms < T0 + HOUR);
}

#[test]
fn writes_the_record_when_first_sync_has_nothing_to_push() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    // Act
    a.sync().unwrap();
    // Assert
    assert_eq!(find(&a.clients().unwrap(), "a").info.name, "A");
}

#[test]
fn rewrites_the_record_when_the_info_changes() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("Old name"));
    a.sync().unwrap();
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    let mut renamed = named("New name");
    if let Some(i) = renamed.client_info.as_mut() {
        i.app_version = "2.0.0".into();
    }
    let mut a2 = open_with(&net, "a", renamed);
    // Act
    a2.sync().unwrap();
    // Assert
    let seen = b.clients().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(find(&seen, "a").info.name, "New name");
    assert_eq!(find(&seen, "a").info.app_version, "2.0.0");
}

#[test]
fn holds_no_client_name_in_the_clear_when_encrypted() {
    // Arrange
    let net = net();
    let enc = |name: &str| ReplicaOptions {
        client_info: Some(ClientInfo {
            name: name.into(),
            platform: "PlatformMarker".into(),
            app_version: "9.8.7-marker".into(),
        }),
        encryption: Some(EncryptionKey::from_bytes([7; 32])),
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", enc("Fred's iPad"));
    let mut b = open_with(&net, "b", enc("Work MacBook"));
    // Act
    a.put("x.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    let seen = a.clients().unwrap();
    // Assert
    let mut names: Vec<_> = seen.iter().map(|r| r.info.name.clone()).collect();
    names.sort();
    assert_eq!(names, ["Fred's iPad", "Work MacBook"]);
    let mut haystack = net.server.all_bytes();
    for k in net.server.keys("bkt") {
        haystack.extend_from_slice(k.as_bytes());
    }
    for needle in [
        "iPad",
        "MacBook",
        "PlatformMarker",
        "9.8.7-marker",
        "last_seen",
    ] {
        assert!(
            !haystack
                .windows(needle.len())
                .any(|w| w == needle.as_bytes()),
            "{needle}"
        );
    }
    assert_eq!(record_keys(&net).len(), 2);
}

#[test]
fn leaves_records_alone_when_compacting_and_collecting_garbage() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    let mut b = open_with(&net, "b", named("B"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    let before = record_keys(&net);
    // Act
    a.compact(&CompactOptions::default()).unwrap();
    net.clock.set(T0 + 48 * HOUR);
    a.gc(24 * HOUR).unwrap();
    // Assert
    assert_eq!(before.len(), 2);
    assert_eq!(record_keys(&net), before);
    assert_eq!(b.clients().unwrap().len(), 2);
}

#[test]
fn removes_only_its_own_record_when_forgetting() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    let mut b = open_with(&net, "b", named("B"));
    a.sync().unwrap();
    b.sync().unwrap();
    // Act
    a.forget_client().unwrap();
    // Assert
    let seen = b.clients().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].id.as_str(), "b");
    a.forget_client().unwrap();
}

#[test]
fn skips_a_record_when_it_cannot_be_read() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    a.sync().unwrap();
    net.server
        .insert("bkt", ".bucketkeep/clients/junk.json", b"not json".to_vec());
    // Act
    let seen = a.clients().unwrap();
    // Assert
    assert_eq!(seen.len(), 1);
}

#[test]
fn skips_a_record_when_it_fails_to_open_under_encryption() {
    // Arrange
    let net = net();
    let enc = ReplicaOptions {
        encryption: Some(EncryptionKey::from_bytes([7; 32])),
        ..named("A")
    };
    let mut a = open_with(&net, "a", enc);
    a.sync().unwrap();
    net.server.insert(
        "bkt",
        ".bucketkeep/clients/forged.json",
        b"plaintext, not sealed".to_vec(),
    );
    // Act
    let seen = a.clients().unwrap();
    // Assert
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].id.as_str(), "a");
}

/// A record as engines older than 0.4 write it: it says nothing about compressed documents.
const OLD_RECORD: &[u8] =
    br#"{"v":1,"name":"Old","platform":"ios","app_version":"0.1.0","last_seen_ms":1}"#;

fn compressing(name: &str) -> ReplicaOptions {
    ReplicaOptions {
        compress: true,
        ..named(name)
    }
}

fn bodies_under(net: &Net, prefix: &str) -> Vec<Vec<u8>> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(prefix))
        .filter_map(|k| net.server.object("bkt", &k))
        .collect()
}

fn is_packed(body: &[u8]) -> bool {
    body.starts_with(b"BKZ1")
}

#[test]
fn advertises_reading_compressed_documents_when_it_publishes_its_record() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", named("A"));
    // Act
    a.sync().unwrap();
    // Assert
    assert!(find(&a.clients().unwrap(), "a").reads_compressed);
}

#[test]
fn reads_no_support_for_compressed_documents_when_record_is_from_an_older_engine() {
    // Arrange
    let net = net();
    net.server
        .insert("bkt", ".bucketkeep/clients/old.json", OLD_RECORD.to_vec());
    let mut a = open_with(&net, "a", named("A"));
    // Act
    let records = a.clients().unwrap();
    // Assert
    assert!(!find(&records, "old").reads_compressed);
}

#[test]
fn writes_plain_journal_entries_when_a_client_cannot_read_compressed_ones() {
    // Arrange
    let net = net();
    net.server
        .insert("bkt", ".bucketkeep/clients/old.json", OLD_RECORD.to_vec());
    let mut a = open_with(&net, "a", compressing("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    // Act
    a.sync().unwrap();
    // Assert
    let bodies = bodies_under(&net, ".bucketkeep/journal/a/");
    assert!(!bodies.is_empty());
    assert!(bodies.iter().all(|b| !is_packed(b)));
}

#[test]
fn writes_a_plain_snapshot_when_a_client_cannot_read_compressed_ones() {
    // Arrange
    let net = net();
    net.server
        .insert("bkt", ".bucketkeep/clients/old.json", OLD_RECORD.to_vec());
    let mut a = open_with(&net, "a", compressing("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    a.compact(&CompactOptions::default()).unwrap();
    // Assert
    let bodies = bodies_under(&net, ".bucketkeep/snapshots/");
    assert!(!bodies.is_empty());
    assert!(bodies.iter().all(|b| !is_packed(b)));
}

#[test]
fn compresses_journal_entries_when_every_other_client_reads_them() {
    // Arrange
    let net = net();
    let mut b = open_with(&net, "b", named("B"));
    b.sync().unwrap();
    let mut a = open_with(&net, "a", compressing("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    // Act
    a.sync().unwrap();
    // Assert
    let bodies = bodies_under(&net, ".bucketkeep/journal/a/");
    assert!(!bodies.is_empty());
    assert!(bodies.iter().all(|b| is_packed(b)));
}

#[test]
fn compresses_when_the_last_older_client_has_moved_to_a_newer_engine() {
    // Arrange
    let net = net();
    net.server
        .insert("bkt", ".bucketkeep/clients/old.json", OLD_RECORD.to_vec());
    let mut a = open_with(&net, "a", compressing("A"));
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let mut upgraded = open_with(&net, "old", named("Old"));
    upgraded.sync().unwrap();
    a.put("a.txt", b"2", PutOptions::default()).unwrap();
    // Act
    a.sync().unwrap();
    // Assert
    let packed = bodies_under(&net, ".bucketkeep/journal/a/")
        .iter()
        .filter(|b| is_packed(b))
        .count();
    assert_eq!(packed, 1);
}
