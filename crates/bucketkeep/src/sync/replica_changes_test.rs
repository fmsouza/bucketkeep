//! Change reporting and the change feed, seen through two replicas.

use super::*;
use crate::json::{self, Value};
use crate::s3::PutObject;
use crate::sync::changes::{Change, ChangeKind, Cursor, Origin};
use crate::sync::testkit;

fn summary(changes: &[Change]) -> Vec<(String, String)> {
    changes
        .iter()
        .map(|c| {
            let kind = match &c.kind {
                ChangeKind::Added => "added".to_string(),
                ChangeKind::Modified => "modified".to_string(),
                ChangeKind::Deleted => "deleted".to_string(),
                ChangeKind::Moved { from } => format!("moved from {from}"),
            };
            (c.path.to_string(), kind)
        })
        .collect()
}

fn row(path: &str, kind: &str) -> (String, String) {
    (path.to_string(), kind.to_string())
}

/// Keeps every blob the replica saves.
#[derive(Clone, Default)]
struct RecordingStore {
    inner: MemoryStateStore,
    saves: Arc<std::sync::Mutex<Vec<String>>>,
}

impl StateStore for RecordingStore {
    fn load(&mut self) -> crate::Result<Option<Vec<u8>>> {
        self.inner.load()
    }

    fn save(&mut self, bytes: &[u8]) -> crate::Result<()> {
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        self.saves.lock().unwrap().push(text);
        self.inner.save(bytes)
    }
}

/// Paths of the entries of `state[key]` (revisions or feed entries).
fn paths_in(state: &Value, key: &str) -> Vec<String> {
    let items = match key {
        "feed" => state.get("feed").and_then(|f| f.get("entries")),
        _ => state.get(key),
    };
    items
        .and_then(Value::as_array)
        .unwrap()
        .iter()
        .map(|i| i.get("path").and_then(Value::as_str).unwrap().to_string())
        .collect()
}

/// Writes `count` files `f/<n>` into the bucket as client `bulk` without going through a
/// replica (a replica saves its whole state on every write).
fn load_bulk(net: &Net, count: u64) {
    let mut client = s3(net, "loader", net.clock.clone());
    let per_commit = 10_000;
    let mut tick = 1;
    for seq in 1..=count.div_ceil(per_commit) {
        let revisions: Vec<_> = (0..per_commit.min(count - (seq - 1) * per_commit))
            .map(|_| {
                let r = testkit::file("bulk", tick, &format!("f/{tick}"), b"v1", &[]);
                tick += 1;
                r
            })
            .collect();
        let body = testkit::commit("bulk", seq, revisions).to_json();
        let key = format!(".bucketkeep/journal/bulk/{seq:016}.json");
        client
            .put_object(PutObject::new(key.as_str(), body.into_bytes()))
            .unwrap();
    }
}

/// A (writes) and B (reads) over a namespace holding `count` files, both synced.
fn synced_pair(count: u64) -> (Net, Rep, Rep, usize) {
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    load_bulk(&net, count);
    a.sync().unwrap();
    let first = b.sync().unwrap().changes.len();
    (net, a, b, first)
}

type Rep = Replica<MemoryS3, MemoryStateStore>;

fn assert_one_edit_reported(count: u64) {
    // Arrange
    let (net, mut a, mut b, first) = synced_pair(count);
    let old = b.stat("f/7").unwrap().rev;
    net.clock.advance(1_000);
    a.put("f/7", b"v2", PutOptions::default()).unwrap();
    let edit = a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(first as u64, count);
    assert!(edit.changes.is_empty());
    assert_eq!(report.changes.len(), 1, "{:?}", summary(&report.changes));
    let c = &report.changes[0];
    assert_eq!(c.path.as_str(), "f/7");
    assert_eq!(c.kind, ChangeKind::Modified);
    assert_eq!(c.client.as_str(), "a");
    assert_eq!(c.origin, Origin::Remote);
    assert_eq!(c.previous.as_ref(), Some(&old));
    assert_eq!(b.stat("f/7").unwrap().rev, c.rev);
}

#[test]
fn reports_only_the_edited_path_when_one_of_two_thousand_is_modified() {
    // Arrange / Act / Assert
    assert_one_edit_reported(2_000);
}

#[test]
#[ignore = "builds a 100 000 path namespace; run with --ignored"]
fn reports_only_the_edited_path_when_one_of_a_hundred_thousand_is_modified() {
    // Arrange / Act / Assert
    assert_one_edit_reported(100_000);
}

#[test]
fn reports_added_and_deleted_once_each_when_remote_creates_then_deletes() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("keep", b"1", PutOptions::default()).unwrap();
    a.put("gone", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let created = b.sync().unwrap();
    a.delete("gone").unwrap();
    a.sync().unwrap();
    let deleted = b.sync().unwrap();
    // Assert
    assert_eq!(
        summary(&created.changes),
        [row("keep", "added"), row("gone", "added")]
    );
    assert_eq!(summary(&deleted.changes), [row("gone", "deleted")]);
    let gone = &deleted.changes[0];
    assert!(gone.previous.is_some());
    assert_eq!(gone.client.as_str(), "a");
}

#[test]
fn reports_nothing_when_a_path_is_created_and_deleted_within_one_pull() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("flash", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.delete("flash").unwrap();
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert!(report.changes.is_empty(), "{:?}", summary(&report.changes));
}

#[test]
fn reports_one_move_and_no_delete_when_remote_renames_a_file() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("old/name", b"x", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.rename("old/name", "new/name").unwrap();
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(
        summary(&report.changes),
        [row("new/name", "moved from old/name")]
    );
    assert_eq!(report.changes[0].previous, None);
}

#[test]
fn reports_each_entry_once_when_remote_renames_a_directory() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("d/x", b"1", PutOptions::default()).unwrap();
    a.put("d/sub/y", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.rename("d", "e").unwrap();
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    let mut got = summary(&report.changes);
    got.sort();
    assert_eq!(
        got,
        [
            row("e/sub/y", "moved from d/sub/y"),
            row("e/x", "moved from d/x")
        ]
    );
}

#[test]
fn reports_the_winning_edit_once_when_last_writer_wins_a_conflict() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("p.txt", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    b.put("p.txt", b"from b", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    a.put("p.txt", b"from a", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(summary(&report.changes), [row("p.txt", "modified")]);
    assert_eq!(report.changes[0].client.as_str(), "a");
    assert_eq!(b.get("p.txt").unwrap(), b"from a");
}

#[test]
fn reports_nothing_when_the_remote_edit_loses_a_conflict() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    a.put("p.txt", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    a.put("p.txt", b"from a", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put("p.txt", b"from b", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert!(report.changes.is_empty(), "{:?}", summary(&report.changes));
    assert_eq!(b.get("p.txt").unwrap(), b"from b");
}

#[test]
fn reports_conflict_copy_once_when_keep_both_settles_a_conflict() {
    // Arrange
    let net = net();
    let keep_both = || with_policy(Policy::KeepBoth);
    let mut a = open_with(&net, "a", keep_both(), MemoryStateStore::new());
    let mut b = open_with(&net, "b", keep_both(), MemoryStateStore::new());
    a.put("p.txt", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    a.put("p.txt", b"from a", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put("p.txt", b"from b", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let on_b = b.sync().unwrap();
    let on_a = a.sync().unwrap();
    // Assert
    assert_eq!(on_b.changes.len(), 1, "{:?}", summary(&on_b.changes));
    assert_eq!(on_b.changes[0].kind, ChangeKind::Added);
    assert!(on_b.changes[0].path.as_str().starts_with("p (conflict a "));
    assert_eq!(on_b.changes[0].origin, Origin::Remote);
    let mut seen = summary(&on_a.changes);
    seen.sort();
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0].1, "added");
    assert!(seen[0].0.starts_with("p (conflict a "));
    assert_eq!(seen[1], row("p.txt", "modified"));
}

#[test]
fn never_saves_folded_revisions_without_their_changes_when_a_pull_settles_a_conflict() {
    // Arrange
    let net = net();
    let keep_both = || with_policy(Policy::KeepBoth);
    let mut a = open_with(&net, "a", keep_both(), MemoryStateStore::new());
    let store = RecordingStore::default();
    let mut b =
        Replica::open(s3(&net, "b", net.clock.clone()), keep_both(), store.clone()).unwrap();
    a.put("p.txt", b"base", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    a.put("p.txt", b"from a", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put("p.txt", b"from b", PutOptions::default()).unwrap();
    a.sync().unwrap();
    store.saves.lock().unwrap().clear();
    // Act
    b.sync().unwrap();
    // Assert
    let saves = store.saves.lock().unwrap().clone();
    assert!(!saves.is_empty());
    for blob in saves {
        let state = json::parse(&blob).unwrap();
        let copies = |key| {
            paths_in(&state, key)
                .into_iter()
                .filter(|p| p.starts_with("p (conflict"))
                .count()
        };
        assert_eq!(copies("revisions"), copies("feed"), "{blob}");
    }
}

#[test]
fn reports_resolver_choice_as_a_local_change_when_the_app_resolves() {
    // Arrange
    let net = net();
    let (mut a, _b) = concurrent_edits(
        &net,
        with_policy(Policy::Manual),
        with_policy(Policy::Manual),
    );
    let cursor = a.change_cursor();
    // Act
    a.resolve("p.txt", Choice::Write(b"merged".to_vec()))
        .unwrap();
    let (changes, _) = a.changes_since(&cursor).unwrap();
    let pulled = a.sync().unwrap();
    // Assert
    assert_eq!(summary(&changes), [row("p.txt", "modified")]);
    assert_eq!(changes[0].origin, Origin::Local);
    assert!(pulled.changes.is_empty());
}

#[test]
fn reports_paths_in_clock_order_when_one_pull_brings_many() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    for name in ["z", "m", "a"] {
        net.clock.advance(10);
        a.put(name, b"1", PutOptions::default()).unwrap();
    }
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    let order: Vec<&str> = report.changes.iter().map(|c| c.path.as_str()).collect();
    assert_eq!(order, ["z", "m", "a"]);
}

#[test]
fn reports_every_visible_path_when_a_snapshot_is_adopted() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.put("q", b"2", PutOptions::default()).unwrap();
    a.sync().unwrap();
    a.compact(&crate::sync::CompactOptions::default()).unwrap();
    let mut b = open(&net, "b");
    // Act
    let report = b.sync().unwrap();
    // Assert
    let mut got = summary(&report.changes);
    got.sort();
    assert_eq!(got, [row("p", "added"), row("q", "added")]);
}

#[test]
fn records_local_edits_in_the_feed_marked_local_when_the_app_writes() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let start = a.change_cursor();
    // Act
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.put("p", b"2", PutOptions::default()).unwrap();
    a.delete("p").unwrap();
    let (changes, next) = a.changes_since(&start).unwrap();
    let (again, _) = a.changes_since(&next).unwrap();
    // Assert
    assert_eq!(
        summary(&changes),
        [row("p", "added"), row("p", "modified"), row("p", "deleted")]
    );
    assert!(changes.iter().all(|c| c.origin == Origin::Local));
    assert!(again.is_empty());
}

#[test]
fn resumes_without_gaps_or_duplicates_when_the_app_crashes_before_applying_changes() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let store = MemoryStateStore::new();
    let mut b = open_with(&net, "b", ReplicaOptions::default(), store.clone());
    let stored = b.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // The app dies here: it never stored the cursor or applied "one".
    drop(b);
    let b = open_with(&net, "b", ReplicaOptions::default(), store.clone());
    let (first, cursor) = b.changes_since(&stored).unwrap();
    let mut b = b;
    // Act
    a.put("two", b"2", PutOptions::default()).unwrap();
    a.delete("one").unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    let (second, cursor2) = b.changes_since(&cursor).unwrap();
    let (replay, _) = b.changes_since(&stored).unwrap();
    // Assert
    assert_eq!(summary(&first), [row("one", "added")]);
    assert_eq!(
        summary(&second),
        [row("two", "added"), row("one", "deleted")]
    );
    let all: Vec<Change> = first.into_iter().chain(second).collect();
    assert_eq!(replay, all);
    assert_eq!(b.changes_since(&cursor2).unwrap().0, Vec::new());
}

#[test]
fn reports_each_change_once_when_a_pull_is_lost_to_a_crash_and_repeated() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let store = MemoryStateStore::new();
    let mut b = open_with(&net, "b", ReplicaOptions::default(), store.clone());
    let cursor = b.change_cursor();
    a.put("one", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    let before_pull = store.deep_copy();
    b.sync().unwrap();
    drop(b);
    // Act: the saved state is the one from before the pull.
    let mut b = open_with(&net, "b", ReplicaOptions::default(), before_pull);
    b.sync().unwrap();
    let (changes, _) = b.changes_since(&cursor).unwrap();
    // Assert
    assert_eq!(summary(&changes), [row("one", "added")]);
}

#[test]
fn keeps_the_feed_when_state_is_saved_and_reopened() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", ReplicaOptions::default(), store.clone());
    let start = a.change_cursor();
    a.put("p", b"1", PutOptions::default()).unwrap();
    let head = a.change_cursor();
    drop(a);
    // Act
    let a = open_with(&net, "a", ReplicaOptions::default(), store);
    let (changes, cursor) = a.changes_since(&start).unwrap();
    // Assert
    assert_eq!(summary(&changes), [row("p", "added")]);
    assert_eq!(cursor, head);
    assert_eq!(Cursor::parse(cursor.as_str()).unwrap(), a.change_cursor());
}

#[test]
fn drops_oldest_changes_and_expires_old_cursors_when_the_feed_is_full() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        change_feed_limit: 2,
        ..ReplicaOptions::default()
    };
    let mut a = open_with(&net, "a", opts, MemoryStateStore::new());
    let start = a.change_cursor();
    a.put("a", b"1", PutOptions::default()).unwrap();
    let mid = a.change_cursor();
    a.put("b", b"1", PutOptions::default()).unwrap();
    a.put("c", b"1", PutOptions::default()).unwrap();
    // Act
    let expired = a.changes_since(&start);
    let kept = a.changes_since(&mid);
    let from_start = a.changes_since(&Cursor::start());
    // Assert
    assert_eq!(expired.unwrap_err(), crate::Error::CursorExpired);
    assert_eq!(from_start.unwrap_err(), crate::Error::CursorExpired);
    assert_eq!(
        summary(&kept.unwrap().0),
        [row("b", "added"), row("c", "added")]
    );
}

#[test]
fn expires_cursor_when_it_belongs_to_state_that_was_lost() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    let cursor = a.change_cursor();
    drop(a);
    net.clock.advance(1);
    let fresh = open(&net, "a");
    // Act
    let result = fresh.changes_since(&cursor);
    // Assert
    assert_eq!(result.unwrap_err(), crate::Error::CursorExpired);
}

#[test]
fn expires_cursor_when_it_points_past_the_feed() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    a.put("p", b"1", PutOptions::default()).unwrap();
    let head = a.change_cursor();
    let ahead = Cursor::parse(&format!("{}9", head.as_str())).unwrap();
    // Act
    let result = a.changes_since(&ahead);
    // Assert
    assert_eq!(result.unwrap_err(), crate::Error::CursorExpired);
}

#[test]
fn rejects_text_when_it_is_not_a_cursor() {
    // Arrange
    let texts = ["", "x", "abc", "zz.1", "ab.x", ".1"];
    // Act
    let rejected: Vec<bool> = texts.iter().map(|t| Cursor::parse(t).is_err()).collect();
    // Assert
    assert_eq!(rejected, [true; 6]);
}

#[test]
fn loads_state_when_it_predates_the_change_feed() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(&net, "a", ReplicaOptions::default(), store.clone());
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    drop(a);
    let saved = String::from_utf8(store.snapshot().unwrap()).unwrap();
    let doc = json::parse(&saved).unwrap();
    let all = doc.as_object().unwrap();
    let kept: Vec<(String, Value)> = all.iter().filter(|(k, _)| k != "feed").cloned().collect();
    assert_ne!(kept.len(), all.len());
    let mut legacy = MemoryStateStore::new();
    legacy
        .save(Value::object(kept).to_json().as_bytes())
        .unwrap();
    // Act
    let mut again = open_with(&net, "a", ReplicaOptions::default(), legacy);
    let start = again.change_cursor();
    again.put("q", b"2", PutOptions::default()).unwrap();
    let (changes, _) = again.changes_since(&start).unwrap();
    // Assert
    assert_eq!(summary(&changes), [row("q", "added")]);
}
