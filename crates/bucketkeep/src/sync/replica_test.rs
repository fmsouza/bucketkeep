use std::sync::Arc;

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{ChunkParams, MemoryStateStore, Policy};
use crate::testing::Fault;
use crate::time::FixedClock;

const T0: u64 = 1_764_400_000_000;
const DAY: u64 = 86_400_000;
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

fn s3(net: &Net, id: &str, clock: Arc<FixedClock>) -> S3Client<Server> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    S3Client::with_clock(config, net.server.clone(), clock)
}

fn open_with(
    net: &Net,
    id: &str,
    opts: ReplicaOptions,
    store: MemoryStateStore,
) -> Replica<Server, MemoryStateStore> {
    Replica::open(s3(net, id, net.clock.clone()), opts, store).unwrap()
}

fn open(net: &Net, id: &str) -> Replica<Server, MemoryStateStore> {
    open_with(net, id, ReplicaOptions::default(), MemoryStateStore::new())
}

fn with_policy(policy: Policy) -> ReplicaOptions {
    ReplicaOptions {
        policy,
        ..ReplicaOptions::default()
    }
}

fn small_chunks() -> ReplicaOptions {
    ReplicaOptions {
        inline_max: 16,
        chunk_params: ChunkParams {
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

fn keys_under(net: &Net, prefix: &str) -> Vec<String> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(prefix))
        .collect()
}

fn blob_puts(net: &Net) -> usize {
    net.server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Put && r.path.contains("/.bucketkeep/blobs/"))
        .count()
}

/// A and B share `p` = "base", then both edit it before syncing.
fn concurrent_edits(
    net: &Net,
    a_opts: ReplicaOptions,
    b_opts: ReplicaOptions,
) -> (
    Replica<Server, MemoryStateStore>,
    Replica<Server, MemoryStateStore>,
) {
    let mut a = open_with(net, "a", a_opts, MemoryStateStore::new());
    let mut b = open_with(net, "b", b_opts, MemoryStateStore::new());
    a.put("p.txt", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    a.put("p.txt", b"from a", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put("p.txt", b"from b", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    (a, b)
}

#[test]
fn shows_file_on_other_replica_when_both_sync() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("notes/a.md", b"hello", PutOptions::default())
        .unwrap();
    // Act
    a.sync().unwrap();
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(b.get("notes/a.md").unwrap(), b"hello");
    assert_eq!(report.pulled, 1);
}

#[test]
fn stores_content_inline_when_it_is_small() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    // Act
    a.put("k", &[7u8; 4096], PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Assert
    assert!(keys_under(&net, ".bucketkeep/blobs/").is_empty());
    assert_eq!(
        keys_under(&net, ".bucketkeep/journal/a/"),
        [".bucketkeep/journal/a/0000000000000001.json"]
    );
}

#[test]
fn stores_content_in_verified_chunks_when_it_is_large() {
    // Arrange
    let net = net();
    let data = bytes(5_000, 1);
    let mut a = open_with(&net, "a", small_chunks(), MemoryStateStore::new());
    let mut b = open_with(&net, "b", small_chunks(), MemoryStateStore::new());
    // Act
    a.put("big.bin", &data, PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert!(keys_under(&net, ".bucketkeep/blobs/").len() > 2);
    assert_eq!(b.get("big.bin").unwrap(), data);
}

#[test]
fn skips_blob_upload_when_content_was_stored_before() {
    // Arrange
    let net = net();
    let data = bytes(5_000, 2);
    let mut a = open_with(&net, "a", small_chunks(), MemoryStateStore::new());
    a.put("one.bin", &data, PutOptions::default()).unwrap();
    net.server.clear_requests();
    // Act
    a.put("two.bin", &data, PutOptions::default()).unwrap();
    // Assert
    assert_eq!(blob_puts(&net), 0);
}

#[test]
fn reports_conflict_when_policy_is_manual() {
    // Arrange
    let net = net();
    let (mut a, mut b) = concurrent_edits(
        &net,
        with_policy(Policy::Manual),
        with_policy(Policy::Manual),
    );
    // Act
    let open_b = b.conflicts();
    let keep = open_b[0].heads[0].clone();
    b.resolve("p.txt", Choice::Keep(keep)).unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert_eq!(open_b.len(), 1);
    assert!(a.conflicts().is_empty());
    assert!(b.conflicts().is_empty());
    assert_eq!(a.get("p.txt").unwrap(), b"from a");
    assert_eq!(b.get("p.txt").unwrap(), b"from a");
}

#[test]
fn resolves_conflict_without_writing_when_last_writer_wins() {
    // Arrange
    let net = net();
    // Act
    let (mut a, mut b) =
        concurrent_edits(&net, ReplicaOptions::default(), ReplicaOptions::default());
    // Assert
    assert!(a.conflicts().is_empty());
    assert_eq!(a.get("p.txt").unwrap(), b"from b");
    assert_eq!(b.get("p.txt").unwrap(), b"from b");
}

#[test]
fn keeps_losing_edit_as_copy_when_policy_keeps_both() {
    // Arrange
    let net = net();
    // Act
    let (mut a, b) = concurrent_edits(
        &net,
        with_policy(Policy::KeepBoth),
        with_policy(Policy::KeepBoth),
    );
    // Assert
    for r in [&a, &b] {
        let names: Vec<String> = r.list("").into_iter().map(|e| e.path.to_string()).collect();
        assert_eq!(names.len(), 2, "{names:?}");
        assert!(names[0].starts_with("p (conflict a "), "{names:?}");
        assert_eq!(names[1], "p.txt");
        assert!(r.conflicts().is_empty());
    }
    assert_eq!(a.get("p.txt").unwrap(), b"from b");
    let copy = a.list("").remove(0).path;
    assert_eq!(a.get(copy.as_str()).unwrap(), b"from a");
}

#[test]
fn converges_when_two_replicas_resolve_same_conflict() {
    // Arrange
    let net = net();
    let (_a, _b) = concurrent_edits(
        &net,
        with_policy(Policy::Manual),
        with_policy(Policy::Manual),
    );
    let mut x = open_with(
        &net,
        "x",
        with_policy(Policy::KeepBoth),
        MemoryStateStore::new(),
    );
    let mut y = open_with(
        &net,
        "y",
        with_policy(Policy::KeepBoth),
        MemoryStateStore::new(),
    );
    // Act
    x.pull().unwrap();
    y.pull().unwrap();
    x.push().unwrap();
    y.push().unwrap();
    x.sync().unwrap();
    // Assert
    for r in [&x, &y] {
        assert_eq!(r.list("").len(), 2);
        assert!(r.conflicts().is_empty());
    }
    assert_eq!(x.list(""), y.list(""));
}

#[test]
fn restores_old_content_when_earlier_revision_is_chosen() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"v1", PutOptions::default()).unwrap();
    net.clock.advance(10);
    a.put("p", b"v2", PutOptions::default()).unwrap();
    let history = a.history("p").unwrap();
    // Act
    a.restore("p", &history[1].rev).unwrap();
    // Assert
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].inline.as_deref(), Some(&b"v2"[..]));
    assert_eq!(a.get("p").unwrap(), b"v1");
    assert_eq!(a.history("p").unwrap().len(), 3);
}

#[test]
fn brings_file_back_when_deleted_revision_is_restored() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    let rev = a.put("p", b"keep me", PutOptions::default()).unwrap();
    a.delete("p").unwrap();
    a.sync().unwrap();
    // Act
    let gone = a.get("p");
    a.restore("p", &rev).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert!(matches!(gone, Err(crate::Error::NotFound(_))));
    assert_eq!(b.get("p").unwrap(), b"keep me");
}

#[test]
fn reuses_blobs_when_file_is_renamed() {
    // Arrange
    let net = net();
    let data = bytes(5_000, 3);
    let mut a = open_with(&net, "a", small_chunks(), MemoryStateStore::new());
    let mut b = open_with(&net, "b", small_chunks(), MemoryStateStore::new());
    a.put("old/name.bin", &data, PutOptions::default()).unwrap();
    a.sync().unwrap();
    net.server.clear_requests();
    // Act
    a.rename("old/name.bin", "new/name.bin").unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(blob_puts(&net), 0);
    assert!(b.stat("old/name.bin").is_none());
    let moved = b.stat("new/name.bin").unwrap();
    assert_eq!(
        moved.moved_from.as_ref().map(LogicalPath::as_str),
        Some("old/name.bin")
    );
    assert_eq!(b.get("new/name.bin").unwrap(), data);
}

#[test]
fn moves_every_entry_when_directory_is_renamed() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("d/x", b"1", PutOptions::default()).unwrap();
    a.put("d/sub/y", b"2", PutOptions::default()).unwrap();
    a.put("dx", b"3", PutOptions::default()).unwrap();
    // Act
    a.rename("d", "e").unwrap();
    // Assert
    let names: Vec<String> = a.list("").into_iter().map(|e| e.path.to_string()).collect();
    assert_eq!(names, ["dx", "e/sub/y", "e/x"]);
}

#[test]
fn fails_integrity_when_blob_is_corrupted() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small_chunks(), MemoryStateStore::new());
    let mut b = open_with(&net, "b", small_chunks(), MemoryStateStore::new());
    a.put("big.bin", &bytes(5_000, 4), PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    let blob = keys_under(&net, ".bucketkeep/blobs/").remove(0);
    net.server.corrupt("bkt", &blob, b"evil".to_vec());
    // Act
    let out = b.get("big.bin");
    // Assert
    assert!(matches!(out, Err(crate::Error::Integrity(_))), "{out:?}");
}

#[test]
fn retries_gap_when_middle_journal_entry_is_missing() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    for (i, p) in ["one", "two", "three"].into_iter().enumerate() {
        a.put(p, &[i as u8], PutOptions::default()).unwrap();
        a.sync().unwrap();
    }
    let key = ".bucketkeep/journal/a/0000000000000002.json";
    let saved = net.server.object("bkt", key).unwrap();
    net.server.remove("bkt", key);
    // Act
    let first = b.sync().unwrap();
    let seen_first: Vec<String> = b.list("").into_iter().map(|e| e.path.to_string()).collect();
    net.server.insert("bkt", key, saved);
    let second = b.sync().unwrap();
    // Assert
    assert_eq!(seen_first, ["one"]);
    assert_eq!(first.gaps.len(), 1);
    assert_eq!(second.pulled, 2);
    assert_eq!(b.list("").len(), 3);
}

fn skipping() -> ReplicaOptions {
    ReplicaOptions {
        skip_damaged: true,
        ..ReplicaOptions::default()
    }
}

const SEQ2: &str = ".bucketkeep/journal/a/0000000000000002.json";

/// Client `a` writes seq 1..=3 (paths one, two, three) with the given options.
fn three_commits(net: &Net, opts: ReplicaOptions) {
    let mut a = open_with(net, "a", opts, MemoryStateStore::new());
    for (i, p) in ["one", "two", "three"].into_iter().enumerate() {
        a.put(p, &[i as u8], PutOptions::default()).unwrap();
        a.sync().unwrap();
    }
}

fn paths(r: &Replica<Server, MemoryStateStore>) -> Vec<String> {
    r.list("").into_iter().map(|e| e.path.to_string()).collect()
}

fn client(id: &str) -> crate::sync::ClientId {
    crate::sync::ClientId::new(id).unwrap()
}

#[test]
fn skips_entry_once_when_journal_entry_is_corrupt_and_option_is_on() {
    // Arrange
    let net = net();
    three_commits(&net, ReplicaOptions::default());
    net.server.corrupt("bkt", SEQ2, b"{ not json".to_vec());
    let mut b = open_with(&net, "b", skipping(), MemoryStateStore::new());
    // Act
    let first = b.sync().unwrap();
    let second = b.sync().unwrap();
    // Assert
    assert_eq!(paths(&b), ["one", "three"]);
    assert_eq!(first.skipped, [(client("a"), 2)]);
    assert!(first.gaps.is_empty(), "{first:?}");
    assert!(second.skipped.is_empty(), "{second:?}");
}

#[test]
fn keeps_waiting_when_journal_entry_is_corrupt_and_option_is_off() {
    // Arrange
    let net = net();
    three_commits(&net, ReplicaOptions::default());
    net.server.corrupt("bkt", SEQ2, b"{ not json".to_vec());
    let mut b = open(&net, "b");
    // Act
    let first = b.sync().unwrap();
    let second = b.sync().unwrap();
    // Assert
    assert_eq!(paths(&b), ["one"]);
    assert_eq!(first.gaps.len(), 1);
    assert_eq!(second.gaps.len(), 1);
    assert!(first.skipped.is_empty() && second.skipped.is_empty());
}

#[test]
fn keeps_waiting_when_journal_entry_is_missing_and_option_is_on() {
    // Arrange
    let net = net();
    three_commits(&net, ReplicaOptions::default());
    net.server.remove("bkt", SEQ2);
    let mut b = open_with(&net, "b", skipping(), MemoryStateStore::new());
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(paths(&b), ["one"]);
    assert_eq!(report.gaps.len(), 1);
    assert!(report.skipped.is_empty());
}

#[test]
fn skips_entry_when_journal_entry_holds_another_seq() {
    // Arrange
    let net = net();
    three_commits(&net, ReplicaOptions::default());
    let first = net
        .server
        .object("bkt", ".bucketkeep/journal/a/0000000000000001.json")
        .unwrap();
    net.server.corrupt("bkt", SEQ2, first);
    let mut b = open_with(&net, "b", skipping(), MemoryStateStore::new());
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(paths(&b), ["one", "three"]);
    assert_eq!(report.skipped, [(client("a"), 2)]);
}

#[test]
fn skips_entry_when_journal_entry_fails_decryption() {
    // Arrange
    let net = net();
    let enc = |skip_damaged| ReplicaOptions {
        encryption: Some(crate::sync::EncryptionKey::from_bytes([9u8; 32])),
        skip_damaged,
        ..ReplicaOptions::default()
    };
    three_commits(&net, enc(false));
    net.server
        .corrupt("bkt", SEQ2, b"not a sealed body".to_vec());
    let mut b = open_with(&net, "b", enc(true), MemoryStateStore::new());
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(paths(&b), ["one", "three"]);
    assert_eq!(report.skipped, [(client("a"), 2)]);
}

#[test]
fn keeps_skip_across_reopen_when_state_is_saved() {
    // Arrange
    let net = net();
    three_commits(&net, ReplicaOptions::default());
    net.server.corrupt("bkt", SEQ2, b"{ not json".to_vec());
    let store = MemoryStateStore::new();
    let mut b = open_with(&net, "b", skipping(), store.clone());
    b.sync().unwrap();
    drop(b);
    let mut again = open_with(&net, "b", skipping(), store);
    // Act
    let report = again.sync().unwrap();
    // Assert
    assert_eq!(paths(&again), ["one", "three"]);
    assert!(report.skipped.is_empty() && report.gaps.is_empty());
}

#[test]
fn loads_state_when_it_predates_the_skipped_field() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", skipping(), store.clone());
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    drop(a);
    let saved = String::from_utf8(store.snapshot().unwrap()).unwrap();
    let old = saved.replacen("\"skipped\":[],", "", 1);
    assert_ne!(saved, old, "{saved}");
    let mut legacy = MemoryStateStore::new();
    legacy.save(old.as_bytes()).unwrap();
    // Act
    let reopened = Replica::open(s3(&net, "a", net.clock.clone()), skipping(), legacy);
    // Assert
    assert_eq!(paths(&reopened.unwrap()), ["p"]);
}

#[test]
fn fails_with_client_id_clash_when_state_is_cloned() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", ReplicaOptions::default(), store.clone());
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let mut twin = open_with(&net, "a", ReplicaOptions::default(), store.deep_copy());
    a.put("p", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    twin.put("q", b"twin", PutOptions::default()).unwrap();
    let out = twin.sync();
    // Assert
    assert!(
        matches!(out, Err(crate::Error::ClientIdClash(_))),
        "{out:?}"
    );
}

#[test]
fn continues_own_journal_when_local_state_is_lost() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    drop(a);
    // Act
    let mut again = open(&net, "a");
    again.put("q", b"2", PutOptions::default()).unwrap();
    again.sync().unwrap();
    // Assert
    assert_eq!(again.get("p").unwrap(), b"1");
    assert_eq!(keys_under(&net, ".bucketkeep/journal/a/").len(), 2);
}

#[test]
fn ignores_future_clock_when_hlc_is_two_days_ahead_of_server() {
    // Arrange
    let net = net();
    let future = Hlc {
        physical_ms: T0 + 2 * DAY,
        logical: 0,
    };
    let mut forged = crate::sync::testkit::file("a", 1, "p", b"from the future", &[]);
    forged.hlc = future;
    forged.rev = RevId::new(future, &forged.client, 1);
    net.server.insert(
        "bkt",
        ".bucketkeep/journal/a/0000000000000001.json",
        crate::sync::testkit::commit("a", 1, vec![forged])
            .to_json()
            .into_bytes(),
    );
    let mut b = open(&net, "b");
    // Act
    let report = b.sync().unwrap();
    let rev = b.put("p", b"now", PutOptions::default()).unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(report.skewed, [ClientId::new("a").unwrap()]);
    let (hlc, _, _) = rev.parts().unwrap();
    assert!(hlc.physical_ms < T0 + DAY, "b's clock followed a's");
    assert_eq!(b.get("p").unwrap(), b"now");
}

#[test]
fn keeps_later_edit_when_the_other_writer_clock_runs_two_days_ahead() {
    // Arrange
    let net = net();
    let ahead = Arc::new(FixedClock::new(T0 + 2 * DAY));
    let mut a = Replica::open(
        s3(&net, "a", ahead.clone()),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    )
    .unwrap();
    let mut b = open(&net, "b");
    a.put("p", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(HOUR);
    ahead.advance(HOUR);
    a.put("p", b"earlier edit on a", PutOptions::default())
        .unwrap();
    net.clock.advance(10 * HOUR);
    ahead.advance(10 * HOUR);
    b.put("p", b"later edit on b", PutOptions::default())
        .unwrap();
    // Act
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert_eq!(b.get("p").unwrap(), b"later edit on b");
    assert_eq!(a.get("p").unwrap(), b"later edit on b");
}

#[test]
fn pulls_commit_when_writer_clock_lags_by_hours() {
    // Arrange
    let net = net();
    let behind = Arc::new(FixedClock::new(T0 - 5 * 3_600_000));
    let mut b = open(&net, "b");
    b.put("seen-first", b"x", PutOptions::default()).unwrap();
    b.sync().unwrap();
    let mut a = Replica::open(
        s3(&net, "a", behind),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    )
    .unwrap();
    a.put("late", b"y", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("late").unwrap(), b"y");
}

#[test]
fn commits_once_when_journal_put_fails_then_retries() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("p", b"1", PutOptions::default()).unwrap();
    net.server.fail_next(
        |r| r.method == Method::Put && r.url.path.contains("/journal/"),
        Fault::DropAfterApply,
    );
    // Act
    a.sync().unwrap();
    a.put("q", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(keys_under(&net, ".bucketkeep/journal/a/").len(), 2);
    assert_eq!(b.history("p").unwrap().len(), 1);
    assert_eq!(b.get("q").unwrap(), b"2");
}

#[test]
fn commits_once_when_push_fails_then_is_retried() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    for _ in 0..4 {
        net.server.fail_next(
            |r| r.method == Method::Put && r.url.path.contains("/journal/"),
            Fault::Status(500, "InternalError"),
        );
    }
    // Act
    let failed = a.sync();
    let retried = a.sync().unwrap();
    // Assert
    assert!(failed.is_err());
    assert_eq!(retried.pushed, 1);
    assert_eq!(
        keys_under(&net, ".bucketkeep/journal/a/"),
        [".bucketkeep/journal/a/0000000000000001.json"]
    );
}

#[test]
fn reads_nothing_again_when_replica_is_reopened_from_saved_state() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let store = MemoryStateStore::new();
    let mut b = open_with(&net, "b", ReplicaOptions::default(), store.clone());
    b.sync().unwrap();
    drop(b);
    net.server.clear_requests();
    // Act
    let mut b = open_with(&net, "b", ReplicaOptions::default(), store);
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("p").unwrap(), b"1");
    let journal_gets = net
        .server
        .requests()
        .iter()
        .filter(|r| {
            r.method == Method::Get && r.path.ends_with(".json") && r.path.contains("/journal/")
        })
        .count();
    assert_eq!(journal_gets, 0);
}

#[test]
fn lists_entries_under_directory_when_prefix_is_given() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    for p in ["d/a", "d/b/c", "dd", "e"] {
        a.put(p, b"x", PutOptions::default()).unwrap();
    }
    // Act
    let names: Vec<String> = a
        .list("d")
        .into_iter()
        .map(|e| e.path.to_string())
        .collect();
    // Assert
    assert_eq!(names, ["d/a", "d/b/c"]);
}

#[test]
fn records_dirs_and_symlinks_when_written() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    let opts = PutOptions {
        mode: Some(0o755),
        mtime_ms: Some(42),
        meta: vec![("k".into(), "v".into())],
    };
    // Act
    a.put_dir("empty", opts.clone()).unwrap();
    a.put_symlink("link", "empty/../x", opts).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    let dir = b.stat("empty").unwrap();
    let link = b.stat("link").unwrap();
    assert_eq!(dir.kind, Kind::Dir);
    assert_eq!(dir.mode, Some(0o755));
    assert_eq!(link.target.as_deref(), Some("empty/../x"));
    assert_eq!(link.mtime_ms, 42);
    assert_eq!(link.meta, vec![("k".to_string(), "v".to_string())]);
}

#[test]
fn rejects_delete_when_path_does_not_exist() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    // Act
    let out = a.delete("nope");
    // Assert
    assert!(matches!(out, Err(crate::Error::NotFound(_))));
}

#[test]
fn keeps_namespaces_apart_when_prefixes_differ() {
    // Arrange
    let net = net();
    let one = ReplicaOptions {
        prefix: "apps/one".into(),
        ..ReplicaOptions::default()
    };
    let two = ReplicaOptions {
        prefix: "apps/two".into(),
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", one, MemoryStateStore::new());
    let mut b = open_with(&net, "b", two, MemoryStateStore::new());
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    b.sync().unwrap();
    // Assert
    assert!(b.stat("p").is_none());
    assert!(keys_under(&net, "apps/one/.bucketkeep/journal/a/").len() == 1);
}

#[test]
fn refuses_bucket_when_layout_is_from_a_newer_version() {
    // Arrange
    let net = net();
    net.server.insert(
        "bkt",
        ".bucketkeep/format.json",
        br#"{"format":99,"engine":"bucketkeep"}"#.to_vec(),
    );
    // Act
    let out = Replica::open(
        s3(&net, "a", net.clock.clone()),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    );
    // Assert
    assert!(matches!(out, Err(crate::Error::Unsupported(_))));
}

#[test]
fn rejects_prefix_when_it_is_not_a_clean_path() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        prefix: "../up".into(),
        ..ReplicaOptions::default()
    };
    // Act
    let out = Replica::open(
        s3(&net, "a", net.clock.clone()),
        opts,
        MemoryStateStore::new(),
    );
    // Assert
    assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
}

#[test]
fn works_without_conditional_writes_when_store_lacks_them() {
    // Arrange
    let net = net();
    net.server.set_conditional_writes(false);
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    // Act
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("p").unwrap(), b"1");
}

#[test]
fn rejects_state_when_it_belongs_to_another_client() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    drop(open_with(
        &net,
        "a",
        ReplicaOptions::default(),
        store.clone(),
    ));
    // Act
    let out = Replica::open(
        s3(&net, "b", net.clock.clone()),
        ReplicaOptions::default(),
        store,
    );
    // Assert
    assert!(matches!(out, Err(crate::Error::State(_))));
}

#[test]
fn writes_new_content_when_conflict_is_resolved_with_write() {
    // Arrange
    let net = net();
    let (mut a, mut b) = concurrent_edits(
        &net,
        with_policy(Policy::Manual),
        with_policy(Policy::Manual),
    );
    // Act
    b.resolve("p.txt", Choice::Write(b"merged".to_vec()))
        .unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert!(a.conflicts().is_empty());
    assert_eq!(a.get("p.txt").unwrap(), b"merged");
}

#[test]
fn deletes_children_when_directory_is_deleted() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("d/x", b"1", PutOptions::default()).unwrap();
    a.put("d/y/z", b"2", PutOptions::default()).unwrap();
    a.put("dd", b"3", PutOptions::default()).unwrap();
    // Act
    a.delete("d").unwrap();
    // Assert
    let names: Vec<String> = a.list("").into_iter().map(|e| e.path.to_string()).collect();
    assert_eq!(names, ["dd"]);
}

#[test]
fn rejects_rename_when_destination_is_inside_source() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("d/x", b"1", PutOptions::default()).unwrap();
    // Act
    let out = a.rename("d", "d/sub");
    // Assert
    assert!(matches!(out, Err(crate::Error::InvalidInput { .. })));
}

// --- namespace ids and re-homing ---

/// A second server holding a copy of everything under `from` at `to`.
fn copy_namespace(src: &Net, from: &str, to: &str) -> Net {
    let dst = net();
    for key in src.server.keys("bkt") {
        if let Some(rest) = key.strip_prefix(from) {
            let data = src.server.object("bkt", &key).unwrap();
            dst.server.insert("bkt", &format!("{to}{rest}"), data);
        }
    }
    dst
}

fn fresh() -> Net {
    net()
}

fn at(prefix: &str) -> ReplicaOptions {
    ReplicaOptions {
        prefix: prefix.into(),
        ..ReplicaOptions::default()
    }
}

fn puts(net: &Net) -> Vec<String> {
    net.server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Put)
        .map(|r| r.path.clone())
        .collect()
}

fn without_namespace(store: &MemoryStateStore, id: &str) -> MemoryStateStore {
    let text = String::from_utf8(store.snapshot().unwrap()).unwrap();
    let legacy = text.replace(&format!("\"namespace\":\"{id}\","), "");
    assert_ne!(legacy, text);
    let mut old = MemoryStateStore::new();
    old.save(legacy.as_bytes()).unwrap();
    old
}

#[test]
fn assigns_namespace_id_when_namespace_is_created() {
    // Arrange
    let net = net();
    // Act
    let a = open_with(&net, "a", at("a"), MemoryStateStore::new());
    let again = open_with(&net, "b", at("a"), MemoryStateStore::new());
    // Assert
    assert_eq!(a.namespace_id().len(), 32);
    assert_eq!(a.namespace_id(), again.namespace_id());
}

#[test]
fn gives_distinct_ids_when_two_namespaces_are_created() {
    // Arrange
    let net = net();
    // Act
    let a = open_with(&net, "a", at("a"), MemoryStateStore::new());
    let b = open_with(&net, "a", at("b"), MemoryStateStore::new());
    // Assert
    assert_ne!(a.namespace_id(), b.namespace_id());
}

#[test]
fn assigns_id_once_when_namespace_predates_ids() {
    // Arrange
    let net = net();
    let old = br#"{"format":1,"engine":"bucketkeep","encrypted":false}"#.to_vec();
    net.server.insert("bkt", "old/.bucketkeep/format.json", old);
    // Act
    let first = open_with(&net, "a", at("old"), MemoryStateStore::new());
    let second = open_with(&net, "b", at("old"), MemoryStateStore::new());
    // Assert
    assert_eq!(first.namespace_id().len(), 32);
    assert_eq!(first.namespace_id(), second.namespace_id());
}

#[test]
fn continues_from_state_when_state_has_no_namespace_id() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("x", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let id = a.namespace_id().to_string();
    let old_store = without_namespace(&store, &id);
    // Act
    let mut again = open_with(&net, "a", at("a"), old_store);
    // Assert
    assert_eq!(again.get("x").unwrap(), b"1");
    assert_eq!(again.namespace_id(), id);
}

#[test]
fn continues_without_uploads_when_namespace_is_copied_to_another_prefix() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("docs/x.txt", b"one", PutOptions::default()).unwrap();
    a.put("big.bin", &bytes(20_000, 3), PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let moved = copy_namespace(&net, "a/", "b/");
    moved.server.clear_requests();
    // Act
    let mut b = open_with(&moved, "a", at("b"), store.clone());
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(b.get("docs/x.txt").unwrap(), b"one");
    assert_eq!(b.namespace_id(), a.namespace_id());
    assert_eq!((report.pulled, report.pushed), (0, 0));
    assert!(puts(&moved).is_empty(), "{:?}", puts(&moved));
}

#[test]
fn pushes_only_staged_work_when_replica_is_rehomed_with_pending_changes() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("old.txt", b"old", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.put("new.txt", b"new", PutOptions::default()).unwrap();
    let moved = copy_namespace(&net, "a/", "b/");
    moved.server.clear_requests();
    // Act
    let mut b = open_with(&moved, "a", at("b"), store.clone());
    b.sync().unwrap();
    let mut other = open_with(&moved, "z", at("b"), MemoryStateStore::new());
    other.sync().unwrap();
    // Assert
    assert_eq!(other.get("new.txt").unwrap(), b"new");
    assert_eq!(other.get("old.txt").unwrap(), b"old");
    assert!(puts(&moved).iter().all(|p| !p.contains("old.txt")));
}

#[test]
fn refuses_with_namespace_mismatch_when_state_meets_another_namespace() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let a = open_with(&net, "a", at("a"), store.clone());
    let expected = a.namespace_id().to_string();
    let other = fresh();
    let stranger = open_with(&other, "z", at("b"), MemoryStateStore::new());
    let found = stranger.namespace_id().to_string();
    // Act
    let res = Replica::open(s3(&other, "a", other.clock.clone()), at("b"), store);
    // Assert
    assert!(
        matches!(&res, Err(Error::NamespaceMismatch { expected: e, found: f }) if *e == expected && *f == found),
        "{res:?}"
    );
}

#[test]
fn refuses_with_namespace_mismatch_when_same_prefix_holds_another_namespace() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    open_with(&net, "a", at("a"), store.clone());
    let other = fresh();
    open_with(&other, "z", at("a"), MemoryStateStore::new());
    // Act
    let res = Replica::open(s3(&other, "a", other.clock.clone()), at("a"), store);
    // Assert
    assert!(
        matches!(res, Err(Error::NamespaceMismatch { .. })),
        "{res:?}"
    );
}

#[test]
fn reports_state_error_when_copied_journals_are_behind_local_cursors() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let stale = copy_namespace(&net, "a/", "b/");
    a.put("two", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let res = Replica::open(s3(&stale, "a", stale.clock.clone()), at("b"), store);
    // Assert
    assert!(
        matches!(&res, Err(Error::State(m)) if m.contains("behind")),
        "{res:?}"
    );
}

#[test]
fn refuses_old_state_when_prefix_changed_and_state_has_no_namespace_id() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let a = open_with(&net, "a", at("a"), store.clone());
    let old_store = without_namespace(&store, a.namespace_id());
    let moved = copy_namespace(&net, "a/", "b/");
    // Act
    let res = Replica::open(s3(&moved, "a", moved.clock.clone()), at("b"), old_store);
    // Assert
    assert!(matches!(res, Err(Error::State(_))), "{res:?}");
}

#[test]
fn creates_nothing_when_state_points_at_a_prefix_without_a_namespace() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    open_with(&net, "a", at("a"), store.clone());
    let empty = fresh();
    // Act
    let res = Replica::open(s3(&empty, "a", empty.clock.clone()), at("b"), store);
    // Assert
    assert!(matches!(res, Err(Error::State(_))), "{res:?}");
    assert!(empty.server.keys("bkt").is_empty());
}

#[test]
fn probes_conditional_writes_again_when_state_moves_to_another_bucket() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    open_with(&net, "a", at("a"), store.clone());
    let moved = fresh();
    moved.server.create_bucket("other");
    for key in net.server.keys("bkt") {
        let data = net.server.object("bkt", &key).unwrap();
        moved.server.insert("other", &key, data);
    }
    let config = Config::new(
        "a",
        "http://127.0.0.1:9000",
        "other",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    moved.server.clear_requests();
    // Act
    Replica::open(
        S3Client::with_clock(config, moved.server.clone(), moved.clock.clone()),
        at("a"),
        store,
    )
    .unwrap();
    // Assert
    assert!(puts(&moved).iter().any(|p| p.contains("/probe/")));
}

#[allow(clippy::duplicate_mod, reason = "one suite, run against each server")]
#[path = "replica_changes_test.rs"]
mod changes;

#[path = "replica_resolver_test.rs"]
mod resolving;
