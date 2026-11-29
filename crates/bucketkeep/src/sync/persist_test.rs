use std::sync::{Arc, Mutex, PoisonError};

use super::*;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{PutOptions, Replica, ReplicaOptions, StateStore};
use crate::testing::MemoryS3;
use crate::time::{Clock, FixedClock, SystemClock};

const T0: u64 = 1_764_400_000_000;

#[derive(Debug, Default)]
struct Inner {
    base: Option<Vec<u8>>,
    log: Vec<Vec<u8>>,
    saves: usize,
    save_bytes: usize,
    appends: usize,
    append_bytes: usize,
    /// Whether `append` is implemented at all.
    logging: bool,
    /// Keep the log on `save`, as a crash between the replace and the cleanup would.
    keep_log_on_save: bool,
}

/// An in-memory store that counts what it is asked to write. Clones share the same bytes.
#[derive(Debug, Clone)]
struct CountingStore(Arc<Mutex<Inner>>);

impl CountingStore {
    fn with_log() -> Self {
        Self(Arc::new(Mutex::new(Inner {
            logging: true,
            ..Inner::default()
        })))
    }

    fn without_log() -> Self {
        Self(Arc::new(Mutex::new(Inner::default())))
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn reset_counts(&self) {
        let mut i = self.inner();
        i.saves = 0;
        i.save_bytes = 0;
        i.appends = 0;
        i.append_bytes = 0;
    }

    fn writes(&self) -> usize {
        let i = self.inner();
        i.saves + i.appends
    }

    fn deep_copy(&self) -> Self {
        let i = self.inner();
        Self(Arc::new(Mutex::new(Inner {
            base: i.base.clone(),
            log: i.log.clone(),
            logging: i.logging,
            keep_log_on_save: i.keep_log_on_save,
            ..Inner::default()
        })))
    }
}

impl StateStore for CountingStore {
    fn load(&mut self) -> Result<Option<Vec<u8>>> {
        Ok(self.inner().base.clone())
    }

    fn save(&mut self, bytes: &[u8]) -> Result<()> {
        let mut i = self.inner();
        i.base = Some(bytes.to_vec());
        i.saves += 1;
        i.save_bytes += bytes.len();
        if !i.keep_log_on_save {
            i.log.clear();
        }
        Ok(())
    }

    fn append(&mut self, record: &[u8]) -> Result<bool> {
        let mut i = self.inner();
        if !i.logging {
            return Ok(false);
        }
        i.log.push(record.to_vec());
        i.appends += 1;
        i.append_bytes += record.len();
        Ok(true)
    }

    fn load_appended(&mut self) -> Result<Vec<Vec<u8>>> {
        Ok(self.inner().log.clone())
    }
}

struct Net {
    server: MemoryS3,
    clock: Arc<FixedClock>,
}

fn net() -> Net {
    let clock = Arc::new(FixedClock::new(T0));
    let server = MemoryS3::new(clock.clone());
    server.add_credentials("ak", "sk");
    server.create_bucket("bkt");
    Net { server, clock }
}

fn open(net: &Net, id: &str, store: CountingStore) -> Replica<MemoryS3, CountingStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let s3 = S3Client::with_clock(config, net.server.clone(), net.clock.clone());
    Replica::open(s3, ReplicaOptions::default(), store).unwrap()
}

fn open_with(
    net: &Net,
    id: &str,
    opts: ReplicaOptions,
    store: CountingStore,
) -> Replica<MemoryS3, CountingStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let s3 = S3Client::with_clock(config, net.server.clone(), net.clock.clone());
    Replica::open(s3, opts, store).unwrap()
}

fn at(prefix: &str) -> ReplicaOptions {
    ReplicaOptions {
        prefix: prefix.into(),
        ..ReplicaOptions::default()
    }
}

/// The last record appended to the log, as text.
fn last_record(store: &CountingStore) -> String {
    let log = store.inner().log.last().cloned().unwrap();
    String::from_utf8(log).unwrap()
}

fn many(n: usize) -> Vec<(String, Vec<u8>, PutOptions)> {
    (0..n)
        .map(|i| {
            (
                format!("d{}/f{i}", i % 100),
                format!("v{i}").into_bytes(),
                PutOptions::default(),
            )
        })
        .collect()
}

#[test]
fn saves_state_once_when_a_hundred_thousand_values_are_put_many() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    store.reset_counts();
    let entries = many(100_000);
    // Act
    let ids = r.put_many(&entries).unwrap();
    // Assert
    assert_eq!(ids.len(), 100_000);
    assert_eq!(store.writes(), 1);
    assert_eq!(r.pending(), 100_000);
    assert_eq!(r.stat("d7/f107").map(|e| e.size), Some(4));
}

#[test]
fn saves_state_once_when_store_keeps_no_log() {
    // Arrange
    let net = net();
    let store = CountingStore::without_log();
    let mut r = open(&net, "a", store.clone());
    store.reset_counts();
    // Act
    r.put_many(&many(500)).unwrap();
    // Assert
    assert_eq!(store.inner().saves, 1);
    assert_eq!(store.inner().appends, 0);
}

#[test]
fn rejects_whole_batch_when_one_path_is_invalid() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    store.reset_counts();
    let entries = vec![
        ("ok".to_string(), b"1".to_vec(), PutOptions::default()),
        ("../bad".to_string(), b"2".to_vec(), PutOptions::default()),
    ];
    // Act
    let err = r.put_many(&entries);
    // Assert
    assert!(err.is_err());
    assert_eq!(r.pending(), 0);
    assert_eq!(store.writes(), 0);
}

#[test]
fn keeps_every_write_when_state_is_reopened_after_appends() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    r.put_many(&many(50)).unwrap();
    r.put("extra", b"x", PutOptions::default()).unwrap();
    r.delete("d1/f1").unwrap();
    let before = r.list("");
    let pending = r.pending();
    drop(r);
    // Act
    let reopened = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(store.inner().saves, 1, "only the first save was whole");
    assert!(store.inner().appends >= 3);
    assert_eq!(reopened.list(""), before);
    assert_eq!(reopened.pending(), pending);
}

#[test]
fn keeps_every_write_when_pushed_and_reopened() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    r.put_many(&many(30)).unwrap();
    r.push().unwrap();
    r.put("later", b"y", PutOptions::default()).unwrap();
    let before = r.list("");
    drop(r);
    // Act
    let mut reopened = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(reopened.list(""), before);
    assert_eq!(reopened.pending(), 1);
    reopened.push().unwrap();
    assert_eq!(reopened.pending(), 0);
}

#[test]
fn ignores_stale_log_when_a_crash_left_it_behind_a_newer_save() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    store.inner().keep_log_on_save = true;
    let mut r = open(&net, "a", store.clone());
    r.put("one", b"1", PutOptions::default()).unwrap();
    let stale = store.inner().log.len();
    assert!(stale > 0);
    // A whole save follows (compaction), but the log is not cleaned.
    r.persist.force_full = true;
    r.save().unwrap();
    r.put("two", b"2", PutOptions::default()).unwrap();
    let before = r.list("");
    drop(r);
    // Act
    let reopened = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(reopened.list(""), before);
    assert_eq!(reopened.pending(), 2, "no revision applied twice");
}

#[test]
fn loads_state_when_it_was_saved_before_the_log_existed() {
    // Arrange
    let net = net();
    let plain = CountingStore::without_log();
    let mut r = open(&net, "a", plain.clone());
    r.put("one", b"1", PutOptions::default()).unwrap();
    drop(r);
    let text = String::from_utf8(plain.inner().base.clone().unwrap()).unwrap();
    let doc = crate::json::parse(&text).unwrap();
    let old: Vec<_> = doc
        .as_object()
        .unwrap()
        .iter()
        .filter(|(k, _)| k != "gen")
        .cloned()
        .collect();
    let old_text = crate::json::Value::object(old).to_json();
    let store = CountingStore::with_log();
    store.inner().base = Some(old_text.into_bytes());
    // Act
    let mut reopened = open(&net, "a", store.clone());
    reopened.put("two", b"2", PutOptions::default()).unwrap();
    drop(reopened);
    let again = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(again.list("").len(), 2);
}

#[test]
fn folds_log_into_a_whole_save_when_it_outgrows_the_state() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    let payload = vec![b'z'; 1000];
    // Act
    for i in 0..3000 {
        r.put(&format!("f{i}"), &payload, PutOptions::default())
            .unwrap();
    }
    // Assert
    let i = store.inner();
    assert!(i.saves > 1, "the log was compacted at least once");
    assert!(i.appends > i.saves, "most writes were appends");
    let log: usize = i.log.iter().map(Vec::len).sum();
    let base = i.base.as_ref().map_or(0, Vec::len);
    assert!(log <= base.max(1 << 20) + 5000);
}

#[test]
fn writes_nothing_when_nothing_changed_since_the_last_save() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    r.put("one", b"1", PutOptions::default()).unwrap();
    store.reset_counts();
    // Act
    r.save().unwrap();
    // Assert
    assert_eq!(store.writes(), 0);
}

#[test]
fn stages_everything_with_one_save_when_a_batch_mixes_writes_and_deletes() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    r.put("gone", b"0", PutOptions::default()).unwrap();
    store.reset_counts();
    // Act
    let n = r
        .batch(|b| {
            b.put("a/1", b"1", PutOptions::default())?;
            b.put("a/1", b"11", PutOptions::default())?;
            b.put_dir("d", PutOptions::default())?;
            b.put_symlink("l", "a/1", PutOptions::default())?;
            b.delete("gone")?;
            b.rename("a/1", "a/2")?;
            Ok(5)
        })
        .unwrap();
    // Assert
    assert_eq!(n, 5);
    assert_eq!(store.writes(), 1);
    assert_eq!(r.get("a/2").unwrap(), b"11");
    assert!(r.stat("gone").is_none());
    assert!(r.conflicts().is_empty());
    assert_eq!(r.state().heads(&LogicalPath::new("a/2").unwrap()).len(), 1);
}

#[test]
fn keeps_staged_revisions_and_returns_the_error_when_a_batch_fails_midway() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store.clone());
    store.reset_counts();
    // Act
    let out: Result<()> = r.batch(|b| {
        b.put("kept", b"1", PutOptions::default())?;
        b.delete("missing")?;
        b.put("never", b"2", PutOptions::default())?;
        Ok(())
    });
    // Assert
    assert!(matches!(out, Err(Error::NotFound(_))));
    assert_eq!(store.writes(), 1);
    assert!(r.stat("kept").is_some());
    assert!(r.stat("never").is_none());
    let again = open(&net, "a", store.deep_copy());
    assert!(again.stat("kept").is_some());
}

#[test]
fn writes_one_staged_marker_when_a_batch_stages_chunked_content() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut r = open(&net, "a", store);
    let big: Vec<u8> = (0..20_000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    let before = net.server.requests().len();
    // Act
    r.batch(|b| {
        for i in 0..5 {
            b.put(&format!("big{i}"), &big, PutOptions::default())?;
        }
        Ok(())
    })
    .unwrap();
    // Assert
    let markers = net.server.requests()[before..]
        .iter()
        .filter(|q| q.method == crate::http::Method::Put && q.path.contains("/staged/"))
        .count();
    assert_eq!(markers, 1);
}

fn pull_one_commit_into_big_state(paths: usize) -> (CountingStore, usize) {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    a.put_many(&many(paths)).unwrap();
    a.push().unwrap();
    drop(a);
    let mut b = open(&net, "b", CountingStore::with_log());
    b.put("from-b", b"hello", PutOptions::default()).unwrap();
    b.push().unwrap();
    drop(b);
    let mut reopened_store = store.deep_copy();
    // Whole state saved once on the way here; count from the reopen.
    let base = reopened_store.load().unwrap().map_or(0, |v| v.len());
    let counting = reopened_store.clone();
    counting.reset_counts();
    // Act
    let mut a = open(&net, "a", reopened_store);
    let report = a.pull().unwrap();
    assert_eq!(report.pulled, 1);
    assert!(a.stat("from-b").is_some());
    (counting, base)
}

#[test]
fn keeps_skipped_entries_when_state_is_appended_and_reopened() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a", CountingStore::without_log());
    for p in ["one", "two", "three"] {
        a.put(p, p.as_bytes(), PutOptions::default()).unwrap();
        a.sync().unwrap();
    }
    net.server.corrupt(
        "bkt",
        ".bucketkeep/journal/a/0000000000000002.json",
        b"{ not json".to_vec(),
    );
    let skipping = ReplicaOptions {
        skip_damaged: true,
        ..ReplicaOptions::default()
    };
    let store = CountingStore::with_log();
    let mut b = open_with(&net, "b", skipping.clone(), store.clone());
    // Act
    let first = b.sync().unwrap();
    drop(b);
    let mut again = open_with(&net, "b", skipping, store.deep_copy());
    let second = again.sync().unwrap();
    // Assert
    assert_eq!(first.skipped.len(), 1, "{first:?}");
    assert_eq!(
        store.inner().saves,
        1,
        "the skip was appended, not saved whole"
    );
    assert!(last_record(&store).contains("skip"));
    assert!(
        second.skipped.is_empty() && second.gaps.is_empty(),
        "{second:?}"
    );
    assert_eq!(again.list("").len(), 2);
}

#[test]
fn keeps_namespace_and_origin_when_state_is_appended_and_reopened() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("one", b"1", PutOptions::default()).unwrap();
    let id = a.namespace_id().to_string();
    drop(a);
    // Act
    let mut again = open_with(&net, "a", at("a"), store.deep_copy());
    again.put("two", b"2", PutOptions::default()).unwrap();
    // Assert
    assert!(!id.is_empty());
    assert_eq!(again.namespace_id(), id);
    let record = last_record(&store);
    assert!(
        record.contains(&format!("\"namespace\":\"{id}\"")),
        "{record}"
    );
    assert!(
        record.contains("\"origin\":\"http://127.0.0.1:9000"),
        "{record}"
    );
    assert_eq!(store.inner().saves, 1);
}

#[test]
fn rewrites_state_whole_when_replica_is_rehomed_then_appends_survive_reopen() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open_with(&net, "a", at("a"), store.clone());
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.put("two", b"2", PutOptions::default()).unwrap();
    let id = a.namespace_id().to_string();
    drop(a);
    let moved = self::net();
    for key in net.server.keys("bkt") {
        if let Some(rest) = key.strip_prefix("a/") {
            let data = net.server.object("bkt", &key).unwrap();
            moved.server.insert("bkt", &format!("b/{rest}"), data);
        }
    }
    let copy = store.deep_copy();
    // Act
    let mut b = open_with(&moved, "a", at("b"), copy.clone());
    b.put("three", b"3", PutOptions::default()).unwrap();
    drop(b);
    let again = open_with(&moved, "a", at("b"), copy.deep_copy());
    // Assert
    let base = String::from_utf8(copy.inner().base.clone().unwrap()).unwrap();
    assert!(
        base.contains("\"prefix\":\"b\""),
        "re-homing rewrote the blob"
    );
    assert!(copy.inner().saves >= 1);
    assert_eq!(again.namespace_id(), id);
    assert_eq!(again.list("").len(), 3);
    assert_eq!(again.pending(), 2);
}

#[test]
fn rewrites_nothing_whole_when_reopened_replica_pulls_one_commit() {
    // Arrange / Act
    let (store, base) = pull_one_commit_into_big_state(20_000);
    // Assert
    let i = store.inner();
    assert_eq!(i.saves, 0, "no whole rewrite");
    assert!(i.appends >= 1);
    assert!(
        i.append_bytes * 100 < base,
        "wrote {} bytes against a {base} byte state",
        i.append_bytes
    );
}

fn feed_ops_in(store: &CountingStore) -> usize {
    store
        .inner()
        .log
        .iter()
        .map(|r| {
            String::from_utf8_lossy(r)
                .matches("\"op\":\"feed\"")
                .count()
        })
        .sum()
}

#[test]
fn keeps_the_feed_when_state_is_appended_and_reopened() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    let start = a.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.put("two", b"2", PutOptions::default()).unwrap();
    a.delete("one").unwrap();
    let (before, head) = a.changes_since(&start).unwrap();
    drop(a);
    // Act
    let a = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(
        store.inner().saves,
        1,
        "the feed was appended, not saved whole"
    );
    assert_eq!(feed_ops_in(&store), 3);
    assert_eq!(before.len(), 3);
    assert_eq!(a.changes_since(&start).unwrap(), (before, head.clone()));
    assert_eq!(a.change_cursor(), head);
}

#[test]
fn keeps_the_feed_when_a_whole_save_folds_the_log() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    let start = a.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.put("two", b"2", PutOptions::default()).unwrap();
    let (before, head) = a.changes_since(&start).unwrap();
    a.persist.force_full = true;
    a.put("three", b"3", PutOptions::default()).unwrap();
    drop(a);
    // Act
    let a = open(&net, "a", store.deep_copy());
    // Assert
    assert_eq!(store.inner().saves, 2);
    let (all, _) = a.changes_since(&start).unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all.get(..2), Some(before.as_slice()));
    assert_ne!(a.change_cursor(), head);
}

#[test]
fn drops_only_the_last_record_when_the_log_has_a_torn_tail() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    let start = a.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.put("two", b"2", PutOptions::default()).unwrap();
    a.put("three", b"3", PutOptions::default()).unwrap();
    drop(a);
    let torn = store.deep_copy();
    torn.inner().log.pop();
    // Act
    let a = open(&net, "a", torn);
    // Assert
    let (changes, _) = a.changes_since(&start).unwrap();
    let paths: Vec<String> = changes.iter().map(|c| c.path.to_string()).collect();
    assert_eq!(paths, ["one", "two"]);
    assert!(
        a.stat("three").is_none(),
        "the revision went with its feed entry"
    );
    assert_eq!(a.pending(), 2);
}

#[test]
fn trims_the_feed_the_same_way_when_it_is_replayed_under_another_limit() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let limited = ReplicaOptions {
        change_feed_limit: 3,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", limited, store.clone());
    let start = a.change_cursor();
    for p in ["a", "b", "c", "d", "e"] {
        a.put(p, b"x", PutOptions::default()).unwrap();
    }
    let head = a.change_cursor();
    let id = head.as_str().split('.').next().unwrap().to_string();
    drop(a);
    // Act
    let roomy = ReplicaOptions {
        change_feed_limit: 100,
        ..ReplicaOptions::default()
    };
    let a = open_with(&net, "a", roomy, store.deep_copy());
    // Assert
    assert_eq!(store.inner().saves, 1);
    let edge = crate::sync::Cursor::parse(&format!("{id}.2")).unwrap();
    let past = crate::sync::Cursor::parse(&format!("{id}.1")).unwrap();
    assert_eq!(a.changes_since(&edge).unwrap().0.len(), 3);
    assert!(matches!(
        a.changes_since(&past),
        Err(crate::Error::CursorExpired)
    ));
    assert_eq!(a.change_cursor(), head);
    assert!(matches!(
        a.changes_since(&start),
        Err(crate::Error::CursorExpired)
    ));
}

#[test]
fn feeds_every_staged_change_with_one_save_when_put_many_runs() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    let start = a.change_cursor();
    store.reset_counts();
    // Act
    a.put_many(&many(200)).unwrap();
    // Assert
    assert_eq!(store.writes(), 1);
    assert_eq!(
        feed_ops_in(&store),
        1,
        "one feed append for the whole batch"
    );
    let (changes, _) = a.changes_since(&start).unwrap();
    assert_eq!(changes.len(), 200);
    assert!(changes.iter().all(
        |c| c.origin == crate::sync::Origin::Local && c.kind == crate::sync::ChangeKind::Added
    ));
    drop(a);
    let reopened = open(&net, "a", store.deep_copy());
    assert_eq!(reopened.changes_since(&start).unwrap().0, changes);
}

#[test]
fn feeds_staged_changes_when_a_batch_fails_midway() {
    // Arrange
    let net = net();
    let store = CountingStore::with_log();
    let mut a = open(&net, "a", store.clone());
    let start = a.change_cursor();
    // Act
    let out = a.batch(|b| {
        b.put("kept", b"1", PutOptions::default())?;
        b.put("../bad", b"2", PutOptions::default())
    });
    // Assert
    assert!(out.is_err());
    let (changes, _) = a.changes_since(&start).unwrap();
    assert_eq!(changes.len(), 1);
    drop(a);
    let reopened = open(&net, "a", store.deep_copy());
    assert_eq!(reopened.changes_since(&start).unwrap().0, changes);
}

#[test]
fn resumes_without_gaps_or_duplicates_when_appended_state_is_reopened_after_a_crash() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a", CountingStore::without_log());
    let store = CountingStore::with_log();
    let mut b = open(&net, "b", store.clone());
    let stored = b.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    drop(b);
    // The app died before applying "one"; the pull's record survived.
    let mut b = open(&net, "b", store.deep_copy());
    let (first, cursor) = b.changes_since(&stored).unwrap();
    // Act
    a.put("two", b"2", PutOptions::default()).unwrap();
    a.delete("one").unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    let (second, _) = b.changes_since(&cursor).unwrap();
    let (replay, _) = b.changes_since(&stored).unwrap();
    // Assert
    assert_eq!(store.inner().saves, 1, "every save was an append");
    assert_eq!(first.len(), 1);
    assert_eq!(second.len(), 2);
    let all: Vec<_> = first.into_iter().chain(second).collect();
    assert_eq!(replay, all);
}

#[test]
fn reports_each_change_once_when_the_pull_record_is_lost_to_a_torn_tail() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a", CountingStore::without_log());
    let store = CountingStore::with_log();
    let mut b = open(&net, "b", store.clone());
    let cursor = b.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    drop(b);
    let torn = store.deep_copy();
    torn.inner().log.pop();
    // Act
    let mut b = open(&net, "b", torn);
    b.sync().unwrap();
    // Assert
    let (changes, _) = b.changes_since(&cursor).unwrap();
    assert_eq!(changes.len(), 1);
    assert_eq!(
        changes.first().map(|c| c.path.to_string()).as_deref(),
        Some("one")
    );
}

#[test]
#[ignore = "heavy: one million paths; run with --ignored --release"]
fn rewrites_state_at_most_once_when_a_million_path_replica_pulls_one_commit() {
    // Arrange / Act
    let started = SystemClock.now_ms();
    let (store, base) = pull_one_commit_into_big_state(1_000_000);
    // Assert
    let i = store.inner();
    assert!(i.saves <= 1, "{} whole saves", i.saves);
    assert!(i.append_bytes * 100 < base);
    assert!(
        SystemClock.now_ms() - started < 300_000,
        "{:?}",
        SystemClock.now_ms() - started
    );
}
