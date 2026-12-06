use std::sync::Arc;

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{EncryptionKey, MemoryStateStore, PutOptions, Replica, ReplicaOptions};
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
    server.add_credentials("ak", "super-secret-key");
    server.create_bucket("bkt");
    Net { server, clock }
}

fn open_with(net: &Net, id: &str, opts: ReplicaOptions) -> Replica<Server, MemoryStateStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "super-secret-key"),
    )
    .unwrap();
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        opts,
        MemoryStateStore::new(),
    )
    .unwrap()
}

fn try_open(
    net: &Net,
    id: &str,
    opts: ReplicaOptions,
) -> crate::Result<Replica<Server, MemoryStateStore>> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "super-secret-key"),
    )
    .unwrap();
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        opts,
        MemoryStateStore::new(),
    )
}

fn keys_under(net: &Net, prefix: &str) -> Vec<String> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(prefix))
        .collect()
}

fn small() -> ReplicaOptions {
    ReplicaOptions {
        inline_max: 16,
        chunk_params: crate::sync::ChunkParams {
            min: 64,
            avg: 256,
            max: 1024,
        },
        ..ReplicaOptions::default()
    }
}

fn bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut g = crate::rand::SplitMix64::new(seed);
    (0..len).map(|_| g.next_u64() as u8).collect()
}

#[test]
fn bootstraps_from_snapshot_when_journal_was_pruned() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    for i in 0..5u8 {
        a.put(&format!("f{i}"), &[i], PutOptions::default())
            .unwrap();
        a.sync().unwrap();
    }
    a.compact(&CompactOptions::default()).unwrap();
    a.put("f5", b"5", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let report = a.compact(&CompactOptions::default()).unwrap();
    // Act
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    b.sync().unwrap();
    // Assert
    assert!(report.journal_deleted >= 5, "{report:?}");
    assert_eq!(b.list("").len(), 6);
    assert_eq!(b.get("f0").unwrap(), [0]);
}

#[test]
fn catches_up_when_replica_cursor_falls_below_pruned_journal() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    a.put("early", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    for i in 0..4u8 {
        a.put(&format!("late{i}"), &[i], PutOptions::default())
            .unwrap();
        a.sync().unwrap();
        a.compact(&CompactOptions::default()).unwrap();
    }
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert!(report.gaps.is_empty(), "{report:?}");
    assert_eq!(b.list("").len(), 5);
}

#[test]
fn continues_sequence_when_own_journal_was_pruned_and_state_lost() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    for i in 0..3u8 {
        a.put(&format!("f{i}"), &[i], PutOptions::default())
            .unwrap();
        a.sync().unwrap();
        a.compact(&CompactOptions::default()).unwrap();
    }
    drop(a);
    // Act
    let mut again = open_with(&net, "a", ReplicaOptions::default());
    again.put("next", b"n", PutOptions::default()).unwrap();
    again.sync().unwrap();
    // Assert
    assert_eq!(again.list("").len(), 4);
    assert!(
        keys_under(&net, ".bucketkeep/journal/a/")
            .contains(&".bucketkeep/journal/a/0000000000000004.json".to_string())
    );
}

#[test]
fn deletes_only_old_unreferenced_blobs_when_collecting_garbage() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    a.put("keep.bin", &bytes(3_000, 1), PutOptions::default())
        .unwrap();
    a.put("drop.bin", &bytes(3_000, 2), PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    a.put("drop.bin", b"tiny now", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let keep_one = CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    };
    a.compact(&keep_one).unwrap();
    a.compact(&keep_one).unwrap();
    let before = keys_under(&net, ".bucketkeep/blobs/").len();
    // Act
    let young = a.gc(24 * HOUR).unwrap();
    net.clock.advance(25 * HOUR);
    let old = a.gc(24 * HOUR).unwrap();
    // Assert
    assert_eq!(young.deleted, 0);
    assert!(old.deleted > 0);
    assert_eq!(
        keys_under(&net, ".bucketkeep/blobs/").len(),
        before - old.deleted
    );
    let mut b = open_with(&net, "b", small());
    b.sync().unwrap();
    assert_eq!(b.get("keep.bin").unwrap(), bytes(3_000, 1));
}

#[test]
fn compacts_and_collects_when_a_damaged_entry_was_skipped() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    for (i, p) in ["one", "two", "three"].into_iter().enumerate() {
        a.put(p, &[i as u8], PutOptions::default()).unwrap();
        a.sync().unwrap();
    }
    net.server.corrupt(
        "bkt",
        ".bucketkeep/journal/a/0000000000000002.json",
        b"{ not json".to_vec(),
    );
    let mut b = open_with(
        &net,
        "b",
        ReplicaOptions {
            skip_damaged: true,
            ..small()
        },
    );
    let synced = b.sync().unwrap();
    let keep_all = CompactOptions {
        retention: Retention {
            keep_last: None,
            keep_newer_than_ms: None,
        },
    };
    // Act
    let compacted = b.compact(&keep_all);
    let collected = b.gc(24 * HOUR);
    // Assert
    assert_eq!(synced.skipped.len(), 1, "{synced:?}");
    assert!(compacted.is_ok(), "{compacted:?}");
    assert!(collected.is_ok(), "{collected:?}");
}

#[test]
fn refuses_maintenance_when_another_replica_holds_the_lease() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    let _held = a.acquire_lease("compact", 60_000).unwrap();
    // Act
    let out = b.compact(&CompactOptions::default());
    // Assert
    assert!(matches!(out, Err(crate::Error::Conflict(_))));
}

#[test]
fn logs_operations_without_secrets_when_oplog_is_on() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        oplog: true,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", opts);
    // Act
    a.put("notes/a.md", b"CONTENT-MARKER", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    // Assert
    let segments = keys_under(&net, ".bucketkeep/logs/a/");
    assert!(!segments.is_empty());
    let text: String = segments
        .iter()
        .map(|k| String::from_utf8(net.server.object("bkt", k).unwrap()).unwrap())
        .collect();
    assert!(text.contains("PutObject"));
    assert!(text.contains(r#""op":"put""#));
    assert!(!text.contains("super-secret-key"));
    assert!(!text.contains("Signature"));
    assert!(!text.contains("CONTENT-MARKER"));
}

#[test]
fn writes_no_log_when_oplog_is_off() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    // Act
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Assert
    assert!(keys_under(&net, ".bucketkeep/logs/").is_empty());
}

fn encrypted() -> ReplicaOptions {
    ReplicaOptions {
        encryption: Some(EncryptionKey::from_bytes([9u8; 32])),
        oplog: true,
        ..small()
    }
}

#[test]
fn stores_no_plaintext_when_encryption_is_on() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", encrypted());
    let mut b = open_with(&net, "b", encrypted());
    let big = [b"BIGSECRET-".repeat(400), bytes(1_000, 3)].concat();
    // Act
    a.put(
        "private/diary-entry.txt",
        b"SMALLSECRET",
        PutOptions::default(),
    )
    .unwrap();
    a.put("private/big-file.bin", &big, PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    b.sync().unwrap();
    // Assert
    let all = net.server.all_bytes();
    for needle in [
        &b"diary-entry"[..],
        b"big-file",
        b"SMALLSECRET",
        b"BIGSECRET",
        b"private/",
    ] {
        assert!(
            !all.windows(needle.len()).any(|w| w == needle),
            "{}",
            String::from_utf8_lossy(needle)
        );
    }
    assert_eq!(b.get("private/diary-entry.txt").unwrap(), b"SMALLSECRET");
    assert_eq!(b.get("private/big-file.bin").unwrap(), big);
}

#[test]
fn refuses_open_when_encryption_key_is_wrong() {
    // Arrange
    let net = net();
    drop(open_with(&net, "a", encrypted()));
    let wrong = ReplicaOptions {
        encryption: Some(EncryptionKey::from_bytes([1u8; 32])),
        ..ReplicaOptions::default()
    };
    // Act
    let bad_key = try_open(&net, "b", wrong);
    let no_key = try_open(&net, "c", ReplicaOptions::default());
    // Assert
    assert!(
        matches!(bad_key, Err(crate::Error::Crypto(_))),
        "{bad_key:?}"
    );
    assert!(
        matches!(no_key, Err(crate::Error::Unsupported(_))),
        "{no_key:?}"
    );
}

#[test]
fn refuses_key_when_bucket_is_not_encrypted() {
    // Arrange
    let net = net();
    drop(open_with(&net, "a", ReplicaOptions::default()));
    // Act
    let out = try_open(&net, "b", encrypted());
    // Assert
    assert!(matches!(out, Err(crate::Error::Unsupported(_))));
}

#[test]
fn materializes_heads_as_plain_objects_when_mirror_is_on() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        mirror: true,
        ..small()
    };
    let mut a = open_with(&net, "a", opts);
    let big = bytes(3_000, 4);
    // Act
    a.put("docs/a.md", b"hello", PutOptions::default()).unwrap();
    a.put("docs/big.bin", &big, PutOptions::default()).unwrap();
    a.sync().unwrap();
    let after_put = (
        net.server.object("bkt", "docs/a.md"),
        net.server.object("bkt", "docs/big.bin"),
    );
    a.delete("docs/a.md").unwrap();
    a.sync().unwrap();
    // Assert
    assert_eq!(after_put.0.as_deref(), Some(&b"hello"[..]));
    assert_eq!(after_put.1, Some(big));
    assert!(net.server.object("bkt", "docs/a.md").is_none());
}

#[test]
fn refuses_mirror_when_encryption_is_on() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        mirror: true,
        ..encrypted()
    };
    // Act
    let out = try_open(&net, "a", opts);
    // Assert
    assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
}

#[test]
fn skips_unchanged_heads_when_mirror_syncs_again() {
    // Arrange
    let net = net();
    let mut a = open_with(
        &net,
        "a",
        ReplicaOptions {
            mirror: true,
            ..ReplicaOptions::default()
        },
    );
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    net.server.clear_requests();
    // Act
    a.sync().unwrap();
    // Assert
    let mirror_puts = net
        .server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Put && r.path == "/bkt/p")
        .count();
    assert_eq!(mirror_puts, 0);
}

#[test]
fn keeps_reused_blob_when_gc_runs_before_the_reusing_commit() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    let mut b = open_with(&net, "b", small());
    let data = bytes(3_000, 5);
    a.put("x.bin", &data, PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.delete("x.bin").unwrap();
    a.sync().unwrap();
    let all = CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    };
    a.compact(&all).unwrap();
    a.compact(&all).unwrap();
    net.clock.advance(25 * HOUR);
    a.put("again.bin", &data, PutOptions::default()).unwrap();
    // Act
    b.gc(24 * HOUR).unwrap();
    a.sync().unwrap();
    // Assert
    let mut c = open_with(&net, "c", small());
    c.sync().unwrap();
    assert_eq!(c.get("again.bin").unwrap(), data);
}

#[test]
fn refuses_gc_when_grace_is_shorter_than_twelve_hours() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    // Act
    let out = a.gc(11 * HOUR);
    // Assert
    assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
}

#[test]
fn sees_quiet_client_when_its_journal_was_compacted() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", ReplicaOptions::default());
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    a.put("a.txt", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    let mut x = open_with(&net, "x", ReplicaOptions::default());
    x.put("x.txt", b"quiet", PutOptions::default()).unwrap();
    x.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    // Act
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("x.txt").unwrap(), b"quiet");
}

#[test]
fn keeps_staged_blobs_when_gc_runs_before_the_push() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    let mut g = open_with(&net, "g", small());
    let data = bytes(3_000, 7);
    a.put("big.bin", &data, PutOptions::default()).unwrap();
    net.clock.advance(13 * HOUR);
    // Act
    g.gc(12 * HOUR).unwrap();
    a.sync().unwrap();
    // Assert
    g.sync().unwrap();
    assert_eq!(g.get("big.bin").unwrap(), data);
}

#[test]
fn collects_blobs_when_their_staged_put_was_pushed_and_dropped() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    a.put("big.bin", &bytes(3_000, 8), PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    a.delete("big.bin").unwrap();
    a.sync().unwrap();
    let all = CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    };
    a.compact(&all).unwrap();
    a.compact(&all).unwrap();
    net.clock.advance(13 * HOUR);
    // Act
    let report = a.gc(12 * HOUR).unwrap();
    // Assert
    assert!(report.deleted > 0, "{report:?}");
}

#[test]
fn refuses_gc_when_a_staged_marker_is_unreadable() {
    // Arrange
    let net = net();
    let mut g = open_with(&net, "g", small());
    net.server.insert(
        "bkt",
        ".bucketkeep/staged/x.json",
        b"{\"chunks\":[1]}".to_vec(),
    );
    // Act
    let result = g.gc(12 * HOUR);
    // Assert
    assert!(
        matches!(result, Err(crate::Error::Conflict(_))),
        "{result:?}"
    );
}

#[test]
fn reports_gap_when_a_snapshot_cursor_is_hostile() {
    // Arrange
    let net = net();
    let hlc = crate::sync::Hlc {
        physical_ms: T0,
        logical: 0,
    }
    .encode();
    net.server.insert(
        "bkt",
        ".bucketkeep/journal/x/0000000000000002.json",
        format!(r#"{{"v":1,"client":"x","seq":2,"hlc":"{hlc}","revisions":[]}}"#).into_bytes(),
    );
    net.server.insert(
        "bkt",
        ".bucketkeep/snapshots/zzzz.json",
        format!(
            r#"{{"v":1,"client":"x","hlc":"{hlc}","cursors":{{"x":5,"victim":18446744073709551615}},"revisions":[]}}"#
        )
        .into_bytes(),
    );
    let mut victim = open_with(&net, "victim", small());
    // Act
    let report = victim.pull().unwrap();
    // Assert
    assert_eq!(report.gaps.len(), 1, "{report:?}");
}

const DAY: u64 = 24 * HOUR;

fn forged_gap(net: &Net, snapshot_hlc: crate::sync::Hlc) {
    let now = crate::sync::Hlc {
        physical_ms: T0,
        logical: 0,
    }
    .encode();
    net.server.insert(
        "bkt",
        ".bucketkeep/journal/x/0000000000000002.json",
        format!(r#"{{"v":1,"client":"x","seq":2,"hlc":"{now}","revisions":[]}}"#).into_bytes(),
    );
    net.server.insert(
        "bkt",
        ".bucketkeep/snapshots/zzzz.json",
        format!(
            r#"{{"v":1,"client":"x","hlc":"{}","cursors":{{"x":1}},"revisions":[]}}"#,
            snapshot_hlc.encode()
        )
        .into_bytes(),
    );
}

#[test]
fn keeps_own_clock_when_adopted_snapshot_is_two_days_ahead() {
    // Arrange
    let net = net();
    forged_gap(
        &net,
        crate::sync::Hlc {
            physical_ms: T0 + 2 * DAY,
            logical: 0,
        },
    );
    let mut victim = open_with(&net, "victim", small());
    victim.pull().unwrap();
    // Act
    let rev = victim.put("p", b"x", PutOptions::default()).unwrap();
    // Assert
    let (hlc, _, _) = rev.parts().unwrap();
    assert!(hlc.physical_ms < T0 + DAY, "{hlc:?}");
}

#[test]
fn bootstraps_from_latest_snapshot_when_an_older_one_has_a_future_name() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    let all = CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    };
    a.put("first", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let first = a.compact(&all).unwrap();
    let body = net.server.object("bkt", &first.snapshot_key).unwrap();
    let future = crate::sync::Hlc {
        physical_ms: T0 + 30 * DAY,
        logical: 0,
    };
    let forged_key = format!(".bucketkeep/snapshots/{}-zz.json", future.encode());
    net.server.insert("bkt", &forged_key, body);
    // Act
    for name in ["second", "third"] {
        net.clock.advance(HOUR);
        a.put(name, b"2", PutOptions::default()).unwrap();
        a.sync().unwrap();
        a.compact(&all).unwrap();
    }
    // Assert
    let mut c = open_with(&net, "c", small());
    c.sync().unwrap();
    let live: Vec<String> = c.list("").into_iter().map(|e| e.path.to_string()).collect();
    assert_eq!(live, ["first", "second", "third"]);
    assert!(net.server.object("bkt", &forged_key).is_none());
}

#[test]
fn takes_lease_when_ttl_is_the_largest_value() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    // Act
    let lease = a.acquire_lease("x", u64::MAX);
    // Assert
    assert!(lease.is_ok(), "{lease:?}");
}

/// Steals the `compact` lease right after the first snapshot write, as another replica would
/// once a slow compaction's lease expired.
#[derive(Debug)]
struct Thief {
    server: Server,
    done: bool,
}

impl crate::http::Transport for Thief {
    fn send(&mut self, req: &crate::http::HttpRequest) -> crate::Result<crate::http::HttpResponse> {
        let resp = self.server.clone().send(req);
        if !self.done && req.method == Method::Put && req.url.path.contains("/snapshots/") {
            self.done = true;
            self.server.insert(
                "bkt",
                ".bucketkeep/leases/compact.json",
                br#"{"holder":"other","lease_token":"other-1","expires_ms":99999999999999}"#
                    .to_vec(),
            );
        }
        resp
    }
}

#[test]
fn stops_compaction_before_deleting_when_the_lease_was_lost() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    let all = CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    };
    for name in ["one", "two"] {
        a.put(name, b"1", PutOptions::default()).unwrap();
        a.sync().unwrap();
        a.compact(&all).unwrap();
    }
    a.put("three", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let journal_before = keys_under(&net, ".bucketkeep/journal/").len();
    let config = Config::new(
        "t",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "super-secret-key"),
    )
    .unwrap();
    let thief = Thief {
        server: net.server.clone(),
        done: false,
    };
    let mut t = Replica::open(
        S3Client::with_clock(config, thief, net.clock.clone()),
        small(),
        MemoryStateStore::new(),
    )
    .unwrap();
    // Act
    let out = t.compact(&all);
    // Assert
    assert!(matches!(out, Err(crate::Error::Conflict(_))), "{out:?}");
    assert_eq!(
        keys_under(&net, ".bucketkeep/journal/").len(),
        journal_before
    );
}

/// Make the state big enough that its snapshot spans several of `part`-byte parts.
fn fill(r: &mut Replica<Server, MemoryStateStore>, files: usize) {
    for i in 0..files {
        let name = format!("photo/{i:05}/develop");
        r.put(&name, &bytes(512, i as u64), PutOptions::default())
            .unwrap();
    }
    r.sync().unwrap();
}

#[test]
fn compacts_when_snapshot_is_larger_than_the_proxys_request_limit() {
    // Arrange
    const LIMIT: usize = 16 * 1024;
    let net = net();
    net.server.set_min_part_size(1024);
    let opts = ReplicaOptions {
        inline_max: 1024,
        part_size: 8 * 1024,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", opts);
    fill(&mut a, 120);
    net.server.clear_requests();
    for _ in 0..4 {
        net.server.fail_next(
            |req| req.body.len() > LIMIT,
            crate::adapter::Fault::Status(413, "EntityTooLarge"),
        );
    }
    // Act
    let report = a.compact(&CompactOptions::default());
    // Assert
    assert!(report.is_ok(), "{report:?}");
    let largest = net
        .server
        .requests()
        .iter()
        .map(|r| r.body_len)
        .max()
        .unwrap();
    assert!(largest <= LIMIT, "a request carried {largest} bytes");
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    b.sync().unwrap();
    assert_eq!(b.list("photo").len(), 120);
}

#[test]
fn writes_compressed_snapshot_that_any_replica_reads_when_compress_is_on() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        inline_max: 1024,
        compress: true,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", opts);
    fill(&mut a, 40);
    a.compact(&CompactOptions::default()).unwrap();
    a.put("late", b"late", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let report = a.compact(&CompactOptions::default()).unwrap();
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    b.sync().unwrap();
    // Assert
    let raw = net.server.object("bkt", &report.snapshot_key).unwrap();
    assert!(raw.starts_with(b"BKZ1"), "snapshot was not compressed");
    assert!(report.journal_deleted > 0, "{report:?}");
    assert_eq!(b.list("photo").len(), 40);
    assert_eq!(b.get("late").unwrap(), b"late");
}

#[test]
fn reads_compressed_journal_entries_when_peer_does_not_compress() {
    // Arrange
    let net = net();
    let packed = ReplicaOptions {
        compress: true,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", packed);
    let mut b = open_with(&net, "b", ReplicaOptions::default());
    // Act
    a.put("doc", &b"{\"x\":1}".repeat(300), PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    let journal = keys_under(&net, ".bucketkeep/journal/a/");
    let raw = net.server.object("bkt", &journal[0]).unwrap();
    assert!(raw.starts_with(b"BKZ1"), "journal entry was not compressed");
    assert_eq!(b.get("doc").unwrap(), b"{\"x\":1}".repeat(300));
}

#[test]
fn round_trips_compressed_documents_when_encryption_is_on() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        compress: true,
        ..encrypted()
    };
    let mut a = open_with(&net, "a", opts);
    a.put("f", b"secret", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    // Act
    let mut b = open_with(&net, "b", encrypted());
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("f").unwrap(), b"secret");
}

fn open_on(
    net: &Net,
    id: &str,
    opts: ReplicaOptions,
    store: MemoryStateStore,
) -> Replica<Server, MemoryStateStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "super-secret-key"),
    )
    .unwrap();
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        opts,
        store,
    )
    .unwrap()
}

/// Revisions in the state last saved to `store`.
fn saved_revisions(store: &MemoryStateStore) -> usize {
    let text = String::from_utf8(store.snapshot().unwrap()).unwrap();
    crate::json::parse(&text)
        .unwrap()
        .get("revisions")
        .unwrap()
        .as_array()
        .unwrap()
        .len()
}

fn is_snapshot_put(req: &crate::http::HttpRequest) -> bool {
    req.method == Method::Put && req.url.path.contains("/snapshots/")
}

fn keep_one() -> CompactOptions {
    CompactOptions {
        retention: Retention {
            keep_last: Some(1),
            keep_newer_than_ms: None,
        },
    }
}

#[test]
fn keeps_local_state_untouched_when_snapshot_upload_fails() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_on(&net, "a", small(), store.clone());
    for i in 0..3u8 {
        a.put(&format!("f{i}"), &[i], PutOptions::default())
            .unwrap();
        a.sync().unwrap();
        a.put(&format!("f{i}"), &[i, i], PutOptions::default())
            .unwrap();
        a.sync().unwrap();
    }
    let before = saved_revisions(&store);
    net.server.fail_next(
        is_snapshot_put,
        crate::adapter::Fault::Status(413, "EntityTooLarge"),
    );
    // Act
    let out = a.compact(&keep_one());
    // Assert
    assert!(out.is_err(), "{out:?}");
    assert_eq!(before, 6);
    assert_eq!(
        saved_revisions(&store),
        before,
        "a failed compaction pruned the state"
    );
    let retried = a.compact(&keep_one());
    assert!(retried.is_ok(), "{retried:?}");
    assert_eq!(saved_revisions(&store), 3);
}

#[test]
fn reads_no_previous_snapshot_when_snapshot_upload_fails() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small());
    a.put("f", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    a.put("g", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    net.server.clear_requests();
    net.server.fail_next(
        is_snapshot_put,
        crate::adapter::Fault::Status(413, "EntityTooLarge"),
    );
    // Act
    let out = a.compact(&CompactOptions::default());
    // Assert
    assert!(out.is_err(), "{out:?}");
    let read_snapshots = net
        .server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Get && r.path.contains("/snapshots/"))
        .count();
    assert_eq!(read_snapshots, 0);
}
