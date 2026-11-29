use super::*;
use crate::sync::testkit::{commit, file, tomb};

fn track(state: &mut State, revisions: Vec<Revision>) -> Vec<Change> {
    let mut tracker = Tracker::default();
    for r in revisions {
        tracker.touch(&r.path, || visible_of(state, &r.path, true));
        state.insert(r);
    }
    tracker.finish(state, true, Origin::Remote)
}

fn kinds(changes: &[Change]) -> Vec<(&str, &str)> {
    changes
        .iter()
        .map(|c| (c.path.as_str(), c.kind.as_str()))
        .collect()
}

fn sample(path: &str, kind: ChangeKind) -> Change {
    let r = file("c1", 1, path, b"1", &[]);
    Change {
        path: r.path,
        kind,
        rev: r.rev,
        previous: None,
        client: r.client,
        hlc: r.hlc,
        origin: Origin::Local,
    }
}

fn feed_with(id: &str) -> Feed {
    let mut feed = Feed::default();
    feed.ensure_id(|| id.to_string());
    feed
}

#[test]
fn reports_one_change_per_path_when_a_batch_edits_it_repeatedly() {
    // Arrange
    let mut state = State::default();
    let a = file("c1", 1, "p", b"1", &[]);
    let b = file("c1", 2, "p", b"2", &[&a]);
    // Act
    let changes = track(&mut state, vec![a.clone(), b.clone()]);
    // Assert
    assert_eq!(kinds(&changes), [("p", "added")]);
    assert_eq!(changes[0].rev, b.rev);
    assert_eq!(changes[0].previous, None);
}

#[test]
fn leaves_a_path_out_when_a_merge_copies_what_it_already_showed() {
    // Arrange
    let mut state = State::default();
    let a = file("c1", 1, "p", b"1", &[]);
    state.insert(a.clone());
    let mut merge = file("c1", 2, "p", b"1", &[&a]);
    merge.mtime_ms = a.mtime_ms;
    // Act
    let changes = track(&mut state, vec![merge]);
    // Assert
    assert!(changes.is_empty());
}

#[test]
fn reports_a_modification_when_only_the_mode_differs() {
    // Arrange
    let mut state = State::default();
    let a = file("c1", 1, "p", b"1", &[]);
    state.insert(a.clone());
    let mut b = file("c1", 2, "p", b"1", &[&a]);
    b.mtime_ms = a.mtime_ms;
    b.mode = Some(0o600);
    // Act
    let changes = track(&mut state, vec![b]);
    // Assert
    assert_eq!(kinds(&changes), [("p", "modified")]);
}

#[test]
fn keeps_the_delete_when_the_destination_does_not_name_it_as_its_source() {
    // Arrange
    let mut state = State::default();
    let a = file("c1", 1, "x", b"1", &[]);
    let b = file("c1", 2, "y", b"2", &[]);
    state.apply(&commit("c1", 1, vec![a.clone(), b]));
    let gone = tomb("c1", 3, "x", &[&a]);
    let other = file("c1", 4, "z", b"3", &[]);
    // Act
    let changes = track(&mut state, vec![gone, other]);
    // Assert
    assert_eq!(kinds(&changes), [("x", "deleted"), ("z", "added")]);
}

#[test]
fn folds_the_source_delete_into_a_move_when_the_destination_names_it() {
    // Arrange
    let mut state = State::default();
    let a = file("c1", 1, "x", b"1", &[]);
    state.insert(a.clone());
    let mut moved = file("c1", 2, "y", b"1", &[]);
    moved.moved_from = Some(a.path.clone());
    let gone = tomb("c1", 3, "x", &[&a]);
    // Act
    let changes = track(&mut state, vec![moved, gone]);
    // Assert
    assert_eq!(kinds(&changes), [("y", "moved")]);
    assert_eq!(
        changes[0].kind,
        ChangeKind::Moved {
            from: a.path.clone()
        }
    );
}

#[test]
fn reports_a_delete_when_a_revision_at_another_path_supersedes_the_only_head() {
    // Arrange
    let mut state = State::default();
    let x = file("c1", 1, "x", b"1", &[]);
    state.insert(x.clone());
    let y = file("c1", 2, "y", b"2", &[&x]);
    let mut tracker = Tracker::default();
    for path in [&y.path, &x.path] {
        tracker.touch(path, || visible_of(&state, path, true));
    }
    state.insert(y);
    // Act
    let changes = tracker.finish(&state, true, Origin::Remote);
    // Assert
    assert_eq!(kinds(&changes), [("x", "deleted"), ("y", "added")]);
    assert_eq!(changes[0].previous.as_ref(), Some(&x.rev));
}

#[test]
fn orders_by_clock_then_client_when_changes_share_a_batch() {
    // Arrange
    let mut state = State::default();
    let late = file("c1", 9, "a", b"1", &[]);
    let early = file("c1", 2, "z", b"1", &[]);
    let tie = file("c0", 9, "m", b"1", &[]);
    // Act
    let changes = track(&mut state, vec![late, early, tie]);
    // Assert
    assert_eq!(
        kinds(&changes),
        [("z", "added"), ("m", "added"), ("a", "added")]
    );
}

#[test]
fn round_trips_through_json_when_the_feed_is_saved() {
    // Arrange
    let mut feed = feed_with("ab12");
    let moved = ChangeKind::Moved {
        from: LogicalPath::new("old").unwrap(),
    };
    feed.append(
        vec![
            sample("a", ChangeKind::Added),
            sample("b", moved),
            sample("c", ChangeKind::Deleted),
        ],
        2,
    );
    // Act
    let json = feed.to_value().to_json();
    let back = Feed::from_value(Some(&crate::json::parse(&json).unwrap())).unwrap();
    // Assert
    assert_eq!(back, feed);
    assert_eq!(
        back.since(&Cursor::parse("ab12.1").unwrap())
            .unwrap()
            .0
            .len(),
        2
    );
}

#[test]
fn starts_empty_when_saved_state_has_no_feed() {
    // Arrange
    let none = Feed::from_value(None).unwrap();
    // Act
    let null = Feed::from_value(Some(&Value::Null)).unwrap();
    // Assert
    assert_eq!(none, Feed::default());
    assert_eq!(null, Feed::default());
}

#[test]
fn rejects_the_feed_when_an_entry_is_malformed() {
    // Arrange
    let doc = r#"{"id":"ab","base":0,"entries":[{"path":"p","kind":"teleported"}]}"#;
    let value = crate::json::parse(doc).unwrap();
    // Act
    let result = Feed::from_value(Some(&value));
    // Assert
    assert!(matches!(result, Err(Error::State(_))));
}

#[test]
fn counts_dropped_entries_when_the_feed_is_trimmed() {
    // Arrange
    let mut feed = feed_with("ab");
    // Act
    feed.append(vec![sample("a", ChangeKind::Added); 5], 3);
    feed.append(vec![sample("b", ChangeKind::Added)], 3);
    // Assert
    assert_eq!(feed.head().as_str(), "ab.6");
    assert_eq!(
        feed.since(&Cursor::parse("ab.3").unwrap()).unwrap().0.len(),
        3
    );
    assert_eq!(
        feed.since(&Cursor::parse("ab.2").unwrap()).unwrap_err(),
        Error::CursorExpired
    );
}

#[test]
fn keeps_nothing_when_the_limit_is_zero() {
    // Arrange
    let mut feed = feed_with("ab");
    // Act
    feed.append(vec![sample("a", ChangeKind::Added)], 0);
    // Assert
    assert_eq!(feed.head().as_str(), "ab.1");
    assert!(feed.since(&feed.head()).unwrap().0.is_empty());
    assert_eq!(
        feed.since(&Cursor::start()).unwrap_err(),
        Error::CursorExpired
    );
}
