//! Pluggable conflict resolution, seen through replicas.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::json::{self, Value};
use crate::sync::resolver::{
    ConflictContext, ConflictResolver, Decision, ExtraWrite, Resolvers, Settled,
};
use crate::sync::{LogicalPath, resolver};
use crate::{Error, Result};

type Node = Replica<MemoryS3, MemoryStateStore>;

fn with_resolver(r: impl ConflictResolver + 'static) -> ReplicaOptions {
    ReplicaOptions {
        resolver: Some(Box::new(r)),
        ..ReplicaOptions::default()
    }
}

/// Keep the newest head and write every other head to `versions/<path>/<client>-<ms>`.
fn keep_newest_and_version_losers(c: &ConflictContext<'_>) -> Result<Decision> {
    let newest = c.deterministic_tiebreak();
    let mut extra = Vec::new();
    for loser in c
        .heads
        .iter()
        .filter(|h| h.rev != newest.rev && h.kind == crate::sync::Kind::File)
    {
        let name = format!(
            "versions/{}/{}-{}",
            c.path, loser.client, loser.hlc.physical_ms
        );
        extra.push(ExtraWrite::new(&name, c.content(&loser.rev)?)?);
    }
    Ok(Decision::Keep(newest.rev.clone()).with(extra))
}

fn doc(bytes: &[u8]) -> Value {
    json::parse(std::str::from_utf8(bytes).unwrap()).unwrap()
}

/// Three-way merge of flat JSON objects: a key changed on one side takes that side's value (the
/// newer side when both changed).
fn merge_json(c: &ConflictContext<'_>) -> Result<Decision> {
    let base = c
        .base
        .ok_or_else(|| Error::invalid("merge", "no common ancestor"))?;
    let base = doc(&c.content(&base.rev)?);
    let older = doc(&c.content(&c.heads[0].rev)?);
    let newer = doc(&c.content(&c.heads[1].rev)?);
    let mut keys: Vec<&str> = [&base, &older, &newer]
        .iter()
        .flat_map(|d| {
            d.as_object()
                .unwrap_or_default()
                .iter()
                .map(|(k, _)| k.as_str())
        })
        .collect();
    keys.sort_unstable();
    keys.dedup();
    let json = |d: &Value, k: &str| d.get(k).map(Value::to_json);
    let mut pairs = Vec::new();
    for k in keys {
        let pick = if json(&newer, k) != json(&base, k) {
            &newer
        } else {
            &older
        };
        if let Some(v) = pick.get(k) {
            pairs.push((k, v.clone()));
        }
    }
    Ok(Decision::Write(Value::object(pairs).to_json().into_bytes()))
}

/// A and B share `path` = `base`, then each edits it, A first (so B is the newer).
fn edited_apart(
    net: &Net,
    path: &str,
    base: &[u8],
    a_opts: ReplicaOptions,
    b_opts: ReplicaOptions,
    a_edit: &[u8],
    b_edit: &[u8],
) -> (Node, Node) {
    let mut a = open_with(net, "a", a_opts, MemoryStateStore::new());
    let mut b = open_with(net, "b", b_opts, MemoryStateStore::new());
    a.put(path, base, PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    a.put(path, a_edit, PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put(path, b_edit, PutOptions::default()).unwrap();
    (a, b)
}

fn paths(r: &Node, prefix: &str) -> Vec<String> {
    r.list(prefix)
        .into_iter()
        .map(|e| e.path.to_string())
        .collect()
}

/// Both replicas edit `p.txt` apart, then sync in `order`, then once more each.
fn versioned_run(order: &[char]) -> (Node, Node) {
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(keep_newest_and_version_losers),
        with_resolver(keep_newest_and_version_losers),
        b"from a",
        b"from b",
    );
    for who in order {
        match who {
            'a' => a.sync().unwrap(),
            _ => b.sync().unwrap(),
        };
    }
    a.sync().unwrap();
    b.sync().unwrap();
    (a, b)
}

#[test]
fn converges_on_one_version_file_when_syncs_run_in_any_order() {
    // Arrange
    let orders: [&[char]; 6] = [
        &['a', 'b', 'a', 'b'],
        &['b', 'a', 'b', 'a'],
        &['a', 'a', 'b', 'b', 'a', 'b'],
        &['b', 'b', 'a', 'a', 'b', 'a'],
        &['a', 'b', 'b', 'a', 'a', 'b'],
        &['b', 'a', 'a', 'b', 'b', 'a'],
    ];
    // Act
    let runs: Vec<(Node, Node)> = orders.iter().map(|o| versioned_run(o)).collect();
    // Assert
    for (order, (mut a, mut b)) in orders.iter().zip(runs) {
        for r in [&mut a, &mut b] {
            assert_eq!(r.get("p.txt").unwrap(), b"from b", "{order:?}");
            let versions = paths(r, "versions");
            assert_eq!(versions.len(), 1, "{order:?}: {versions:?}");
            assert_eq!(r.get(&versions[0]).unwrap(), b"from a", "{order:?}");
        }
        assert_eq!(paths(&a, ""), paths(&b, ""), "{order:?}");
    }
}

#[test]
fn writes_one_version_file_when_several_replicas_settle_the_same_conflict() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::manual()),
        with_resolver(resolver::manual()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    b.sync().unwrap();
    let mut x = open_with(
        &net,
        "x",
        with_resolver(keep_newest_and_version_losers),
        MemoryStateStore::new(),
    );
    let mut y = open_with(
        &net,
        "y",
        with_resolver(keep_newest_and_version_losers),
        MemoryStateStore::new(),
    );
    // Act
    x.pull().unwrap();
    y.pull().unwrap();
    x.push().unwrap();
    y.push().unwrap();
    x.sync().unwrap();
    y.sync().unwrap();
    // Assert
    for r in [&mut x, &mut y] {
        let versions = paths(r, "versions");
        assert_eq!(versions.len(), 1, "{versions:?}");
        assert_eq!(r.get(&versions[0]).unwrap(), b"from a");
        assert_eq!(r.get("p.txt").unwrap(), b"from b");
    }
    assert_eq!(x.list(""), y.list(""));
}

#[test]
fn deletes_on_both_replicas_when_resolver_prefers_delete() {
    // Arrange
    let net = net();
    let routes = || {
        Resolvers::new()
            .on("photos/*/deleted", resolver::prefer_delete())
            .fallback(resolver::lww())
    };
    let mut a = open_with(&net, "a", with_resolver(routes()), MemoryStateStore::new());
    let mut b = open_with(&net, "b", with_resolver(routes()), MemoryStateStore::new());
    a.put("photos/p1/deleted", b"flag", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    b.delete("photos/p1/deleted").unwrap();
    net.clock.advance(1_000);
    a.put("photos/p1/deleted", b"edited later", PutOptions::default())
        .unwrap();
    // Act
    b.sync().unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert!(a.stat("photos/p1/deleted").is_none());
    assert!(b.stat("photos/p1/deleted").is_none());
    assert!(a.conflicts().is_empty() && b.conflicts().is_empty());
}

#[test]
fn leaves_edit_standing_when_route_does_not_prefer_delete() {
    // Arrange
    let net = net();
    let routes = || {
        Resolvers::new()
            .on("photos/*/deleted", resolver::prefer_delete())
            .fallback(resolver::lww())
    };
    let mut a = open_with(&net, "a", with_resolver(routes()), MemoryStateStore::new());
    let mut b = open_with(&net, "b", with_resolver(routes()), MemoryStateStore::new());
    a.put("photos/p1/develop.json", b"{}", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    b.delete("photos/p1/develop.json").unwrap();
    net.clock.advance(1_000);
    a.put(
        "photos/p1/develop.json",
        b"{\"x\":1}",
        PutOptions::default(),
    )
    .unwrap();
    // Act
    b.sync().unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert_eq!(a.get("photos/p1/develop.json").unwrap(), b"{\"x\":1}");
    assert_eq!(b.get("photos/p1/develop.json").unwrap(), b"{\"x\":1}");
}

#[test]
fn hands_base_and_both_heads_to_a_merge_when_resolver_merges_json() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "doc.json",
        br#"{"a":1,"b":1}"#,
        with_resolver(merge_json),
        with_resolver(merge_json),
        br#"{"a":2,"b":1}"#,
        br#"{"a":1,"b":2}"#,
    );
    // Act
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    let path = LogicalPath::new("doc.json").unwrap();
    for r in [&mut a, &mut b] {
        assert_eq!(r.get("doc.json").unwrap(), br#"{"a":2,"b":2}"#);
        assert_eq!(r.state().heads(&path).len(), 1);
        assert!(r.conflicts().is_empty());
    }
}

#[test]
fn settles_every_decision_once_when_syncs_repeat() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(resolver::lww()),
        b"from a",
        b"from b",
    );
    let mut seen: Vec<(char, Vec<Settled>)> = Vec::new();
    // Act
    for who in ['a', 'b', 'a', 'b', 'a', 'b'] {
        let node = if who == 'a' { &mut a } else { &mut b };
        seen.push((who, node.sync().unwrap().settled));
    }
    // Assert
    let by = |who: char| -> Vec<&Settled> {
        seen.iter()
            .filter(|(w, _)| *w == who)
            .flat_map(|(_, s)| s)
            .collect()
    };
    for who in ['a', 'b'] {
        assert_eq!(by(who).len(), 1, "{who}");
    }
}

#[test]
fn names_winner_and_losers_when_a_decision_is_reported() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(resolver::lww()),
        b"from a",
        b"from b",
    );
    let heads: Vec<_> = {
        a.sync().unwrap();
        b.sync().unwrap();
        b.state()
            .heads(&LogicalPath::new("p.txt").unwrap())
            .iter()
            .map(|r| r.rev.clone())
            .collect()
    };
    // Act
    let report = b.sync().unwrap();
    let again = a.sync().unwrap();
    // Assert
    assert_eq!(heads.len(), 2);
    assert!(
        report.settled.is_empty(),
        "b already settled in its first sync"
    );
    let s = &again.settled[0];
    assert_eq!(s.path.as_str(), "p.txt");
    assert_eq!(s.decision, Decision::Keep(heads[1].clone()));
    assert_eq!(s.winner, heads[1]);
    assert_eq!(s.losers, [heads[0].clone()]);
    assert_eq!(again.conflicts_resolved, 1);
}

#[test]
fn writes_nothing_when_decision_matches_the_local_outcome() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(resolver::lww()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    // Assert
    assert_eq!(report.settled.len(), 1);
    assert_eq!(report.pushed, 1, "only b's own edit");
    assert_eq!(b.get("p.txt").unwrap(), b"from b");
}

#[test]
fn writes_a_settlement_when_decision_differs_from_the_local_outcome() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(resolver::lww()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    b.sync().unwrap();
    let mut x = open_with(
        &net,
        "x",
        with_resolver(|c: &ConflictContext<'_>| Ok(Decision::Keep(c.heads[0].rev.clone()))),
        MemoryStateStore::new(),
    );
    // Act
    x.sync().unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    for r in [&mut x, &mut a, &mut b] {
        assert_eq!(r.get("p.txt").unwrap(), b"from a");
    }
    assert_eq!(
        a.state().heads(&LogicalPath::new("p.txt").unwrap()).len(),
        1
    );
}

#[test]
fn asks_resolver_again_when_a_second_round_of_settlements_disagrees() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::manual()),
        with_resolver(resolver::manual()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    b.sync().unwrap();
    // Each replica merges differently the first time and agrees when it sees both merges.
    let merging = |tag: &'static str| {
        move |c: &ConflictContext<'_>| -> Result<Decision> {
            let merged = c.heads.iter().all(|h| {
                h.inline
                    .as_deref()
                    .is_some_and(|d| d.starts_with(b"merged-"))
            });
            if merged {
                Ok(Decision::Keep(c.deterministic_tiebreak().rev.clone()))
            } else {
                Ok(Decision::Write(format!("merged-{tag}").into_bytes()))
            }
        }
    };
    let mut x = open_with(
        &net,
        "x",
        with_resolver(merging("x")),
        MemoryStateStore::new(),
    );
    let mut y = open_with(
        &net,
        "y",
        with_resolver(merging("y")),
        MemoryStateStore::new(),
    );
    // Act
    x.pull().unwrap();
    y.pull().unwrap();
    x.push().unwrap();
    y.push().unwrap();
    let first = x.sync().unwrap();
    y.sync().unwrap();
    x.sync().unwrap();
    // Assert
    assert_eq!(first.settled.len(), 1, "x settles the two merges");
    assert!(first.settled[0].decision == Decision::Keep(first.settled[0].winner.clone()));
    assert_eq!(x.get("p.txt").unwrap(), y.get("p.txt").unwrap());
    assert!(x.conflicts().is_empty() && y.conflicts().is_empty());
}

#[test]
fn keeps_conflict_open_and_reports_it_when_resolver_defers() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::manual()),
        with_resolver(resolver::manual()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    let report = b.sync().unwrap();
    let open = b.conflicts();
    let flagged = b.stat("p.txt").map(|e| e.conflicted);
    // Assert
    assert!(report.settled.is_empty());
    assert_eq!(report.conflicts_open, 1);
    assert_eq!(report.conflicts_resolved, 0);
    assert_eq!(open.len(), 1);
    assert_eq!(flagged, Some(true));
}

#[test]
fn settles_deferred_conflict_when_the_app_resolves_it_by_hand() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::manual()),
        with_resolver(resolver::manual()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    b.sync().unwrap();
    let keep = b.conflicts()[0].heads[0].clone();
    // Act
    b.resolve("p.txt", Choice::Keep(keep)).unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert!(a.conflicts().is_empty() && b.conflicts().is_empty());
    assert_eq!(a.get("p.txt").unwrap(), b"from a");
}

#[test]
fn hides_settled_conflict_from_the_open_list_when_nothing_was_written() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(resolver::lww()),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    b.sync().unwrap();
    // Assert
    assert!(b.conflicts().is_empty());
    assert_eq!(b.stat("p.txt").map(|e| e.conflicted), Some(false));
}

#[test]
fn asks_resolver_once_when_the_same_heads_stay_in_conflict() {
    // Arrange
    let net = net();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let counting = move |c: &ConflictContext<'_>| -> Result<Decision> {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(Decision::Keep(c.deterministic_tiebreak().rev.clone()))
    };
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(counting),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    for _ in 0..4 {
        b.sync().unwrap();
    }
    // Assert
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn reports_settlement_in_changes_when_a_delete_wins_over_the_shown_edit() {
    // Arrange
    let net = net();
    let mut a = open_with(
        &net,
        "a",
        with_resolver(resolver::prefer_delete()),
        MemoryStateStore::new(),
    );
    let mut b = open_with(
        &net,
        "b",
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    );
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    net.clock.advance(1_000);
    b.delete("p").unwrap();
    net.clock.advance(1_000);
    a.put("p", b"2", PutOptions::default()).unwrap();
    b.sync().unwrap();
    let cursor = a.change_cursor();
    // Act
    let report = a.sync().unwrap();
    let (fed, _) = a.changes_since(&cursor).unwrap();
    // Assert
    assert_eq!(report.changes.len(), 1);
    assert_eq!(report.changes[0].path.as_str(), "p");
    assert_eq!(report.changes[0].kind, crate::sync::ChangeKind::Deleted);
    assert_eq!(fed, report.changes);
    assert!(a.stat("p").is_none());
}

#[test]
fn keeps_settlement_when_state_is_saved_and_reopened() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let mut a = open_with(
        &net,
        "a",
        with_resolver(resolver::prefer_delete()),
        store.clone(),
    );
    let mut b = open_with(
        &net,
        "b",
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    );
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    b.delete("p").unwrap();
    net.clock.advance(1_000);
    a.put("p", b"2", PutOptions::default()).unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    drop(a);
    // Act
    let mut a = open_with(&net, "a", with_resolver(resolver::prefer_delete()), store);
    let pulled = a.sync().unwrap();
    // Assert
    assert!(a.stat("p").is_none());
    assert!(pulled.changes.is_empty());
    assert_eq!(a.state().heads(&LogicalPath::new("p").unwrap()).len(), 1);
}

#[test]
fn keeps_loser_as_copy_when_resolver_asks_for_both() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::keep_both()),
        with_resolver(resolver::keep_both()),
        b"from a",
        b"from b",
    );
    // Act
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    for r in [&mut a, &mut b] {
        let names = paths(r, "");
        assert_eq!(names.len(), 2, "{names:?}");
        assert_eq!(r.get("p.txt").unwrap(), b"from b");
        assert_eq!(r.get(&names[0]).unwrap(), b"from a");
    }
}

#[test]
fn fails_the_pull_and_asks_again_when_the_resolver_errors() {
    // Arrange
    let net = net();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let flaky = move |c: &ConflictContext<'_>| -> Result<Decision> {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(Error::invalid("resolver", "not now"));
        }
        Ok(Decision::Keep(c.deterministic_tiebreak().rev.clone()))
    };
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(flaky),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    let failed = b.sync();
    let retried = b.sync();
    // Assert
    assert!(failed.is_err());
    assert_eq!(retried.unwrap().settled.len(), 1);
    assert_eq!(b.get("p.txt").unwrap(), b"from b");
}

#[test]
fn refuses_decision_when_it_keeps_a_revision_that_is_not_a_head() {
    // Arrange
    let net = net();
    let stranger = a_rev();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(move |_: &ConflictContext<'_>| Ok(Decision::Keep(stranger.clone()))),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    let result = b.sync();
    // Assert
    assert!(result.is_err());
}

#[test]
fn refuses_decision_when_an_extra_write_targets_the_conflicted_path() {
    // Arrange
    let net = net();
    let (mut a, mut b) = edited_apart(
        &net,
        "p.txt",
        b"base",
        with_resolver(resolver::lww()),
        with_resolver(|c: &ConflictContext<'_>| {
            Ok(Decision::Keep(c.deterministic_tiebreak().rev.clone())
                .with(vec![ExtraWrite::new("p.txt", b"x".to_vec())?]))
        }),
        b"from a",
        b"from b",
    );
    a.sync().unwrap();
    // Act
    let result = b.sync();
    // Assert
    assert!(result.is_err());
}

fn a_rev() -> RevId {
    crate::sync::testkit::file("zz", 1, "other", b"x", &[]).rev
}

#[test]
fn keeps_attributes_when_decision_writes_a_merge() {
    // Arrange
    let net = net();
    let merged = |_: &ConflictContext<'_>| Ok(Decision::Write(b"merged".to_vec()));
    let mut a = open_with(
        &net,
        "a",
        with_resolver(resolver::lww()),
        MemoryStateStore::new(),
    );
    let mut b = open_with(&net, "b", with_resolver(merged), MemoryStateStore::new());
    let tagged = PutOptions {
        mode: Some(0o640),
        meta: vec![("tag".into(), "blue".into())],
        ..PutOptions::default()
    };
    a.put("p", b"from a", PutOptions::default()).unwrap();
    net.clock.advance(1_000);
    b.put("p", b"from b", tagged).unwrap();
    a.sync().unwrap();
    // Act
    b.sync().unwrap();
    // Assert
    let shown = b.stat("p").unwrap();
    assert_eq!(b.get("p").unwrap(), b"merged");
    assert_eq!(shown.mode, Some(0o640));
    assert_eq!(shown.meta, [("tag".to_string(), "blue".to_string())]);
}

#[test]
fn keeps_newest_without_a_version_when_the_loser_is_a_delete() {
    // Arrange
    let net = net();
    let mut a = open_with(
        &net,
        "a",
        with_resolver(keep_newest_and_version_losers),
        MemoryStateStore::new(),
    );
    let mut b = open_with(
        &net,
        "b",
        with_resolver(keep_newest_and_version_losers),
        MemoryStateStore::new(),
    );
    a.put("p", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    b.delete("p").unwrap();
    net.clock.advance(1_000);
    a.put("p", b"2", PutOptions::default()).unwrap();
    // Act
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    assert_eq!(a.get("p").unwrap(), b"2");
    assert!(paths(&a, "versions").is_empty());
}
