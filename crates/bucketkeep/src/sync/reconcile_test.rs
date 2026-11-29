use super::*;
use crate::sync::{Hlc, RevId};

fn p(s: &str) -> LogicalPath {
    LogicalPath::new(s).unwrap()
}

fn rev(n: u64) -> RevId {
    RevId::new(
        Hlc {
            physical_ms: 1_000 + n,
            logical: 0,
        },
        &crate::sync::ClientId::new("r").unwrap(),
        n,
    )
}

fn local(path: &str, data: &[u8]) -> LocalEntry {
    LocalEntry {
        path: p(path),
        kind: Kind::File,
        size: data.len() as u64,
        mtime_ms: 5,
        mode: Some(0o644),
        content_hash: Some(hash_hex(data)),
        target: None,
    }
}

fn local_dir(path: &str) -> LocalEntry {
    LocalEntry {
        kind: Kind::Dir,
        size: 0,
        content_hash: None,
        ..local(path, b"")
    }
}

fn remote(path: &str, data: &[u8], n: u64) -> Entry {
    Entry {
        path: p(path),
        kind: Kind::File,
        size: data.len() as u64,
        mtime_ms: 5,
        mode: Some(0o644),
        target: None,
        meta: Vec::new(),
        rev: rev(n),
        content_hash: Some(hash_hex(data)),
        moved_from: None,
        conflicted: false,
    }
}

fn remote_dir(path: &str, n: u64) -> Entry {
    Entry {
        kind: Kind::Dir,
        size: 0,
        content_hash: None,
        ..remote(path, b"", n)
    }
}

fn base_of(pairs: &[(&LocalEntry, u64)]) -> BaseIndex {
    let mut b = BaseIndex::default();
    for (l, n) in pairs {
        b.insert(BaseEntry::of(l, rev(*n)));
    }
    b
}

fn paths(v: &[LogicalPath]) -> Vec<&str> {
    v.iter().map(LogicalPath::as_str).collect()
}

#[test]
fn does_nothing_when_neither_side_changed() {
    // Arrange
    let l = local("a.txt", b"1");
    let base = base_of(&[(&l, 1)]);
    // Act
    let out = plan(&[l], &base, &[remote("a.txt", b"1", 1)]);
    // Assert
    assert!(out.is_empty(), "{out:?}");
}

#[test]
fn uploads_file_when_only_local_changed() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(&[local("a.txt", b"22")], &base, &[remote("a.txt", b"1", 1)]);
    // Assert
    assert_eq!(paths(&out.uploads), ["a.txt"]);
    assert!(out.downloads.is_empty());
}

#[test]
fn uploads_mode_change_when_only_permissions_changed() {
    // Arrange
    let old = local("run.sh", b"#!");
    let base = base_of(&[(&old, 1)]);
    let now = LocalEntry {
        mode: Some(0o755),
        ..old.clone()
    };
    // Act
    let out = plan(&[now], &base, &[remote("run.sh", b"#!", 1)]);
    // Assert
    assert_eq!(paths(&out.uploads), ["run.sh"]);
}

#[test]
fn downloads_file_when_only_remote_changed() {
    // Arrange
    let l = local("a.txt", b"1");
    let base = base_of(&[(&l, 1)]);
    // Act
    let out = plan(&[l], &base, &[remote("a.txt", b"2", 2)]);
    // Assert
    assert_eq!(out.downloads.len(), 1);
    assert_eq!(out.downloads[0].rev, rev(2));
    assert!(out.uploads.is_empty());
}

#[test]
fn uploads_and_downloads_when_sides_created_different_paths() {
    // Arrange
    let base = BaseIndex::default();
    // Act
    let out = plan(
        &[local("mine.txt", b"m")],
        &base,
        &[remote("theirs.txt", b"t", 1)],
    );
    // Assert
    assert_eq!(paths(&out.uploads), ["mine.txt"]);
    assert_eq!(out.downloads[0].path.as_str(), "theirs.txt");
}

#[test]
fn marks_conflict_when_both_sides_changed_differently() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(
        &[local("a.txt", b"local")],
        &base,
        &[remote("a.txt", b"remote", 2)],
    );
    // Assert
    assert_eq!(
        out.conflicts,
        [PlanConflict {
            path: p("a.txt"),
            keep_local_at_path: false
        }]
    );
    assert!(out.uploads.is_empty() && out.downloads.is_empty());
}

#[test]
fn settles_without_transfer_when_both_sides_made_same_change() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(
        &[local("a.txt", b"same")],
        &base,
        &[remote("a.txt", b"same", 2)],
    );
    // Assert
    assert!(out.uploads.is_empty() && out.downloads.is_empty() && out.conflicts.is_empty());
    assert_eq!(out.settled.len(), 1);
    assert_eq!(
        out.settled[0].1.as_ref().map(|e| e.rev.clone()),
        Some(rev(2))
    );
}

#[test]
fn deletes_remote_when_local_deleted_unchanged_file() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(&[], &base, &[remote("a.txt", b"1", 1)]);
    // Assert
    assert_eq!(paths(&out.remote_deletes), ["a.txt"]);
}

#[test]
fn deletes_local_when_remote_deleted_unchanged_file() {
    // Arrange
    let l = local("a.txt", b"1");
    let base = base_of(&[(&l, 1)]);
    // Act
    let out = plan(&[l], &base, &[]);
    // Assert
    assert_eq!(paths(&out.local_deletes), ["a.txt"]);
}

#[test]
fn downloads_remote_edit_when_local_deleted_it() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(&[], &base, &[remote("a.txt", b"edited", 2)]);
    // Assert
    assert_eq!(out.downloads.len(), 1);
    assert!(out.remote_deletes.is_empty());
}

#[test]
fn uploads_local_edit_when_remote_deleted_it() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(&[local("a.txt", b"edited")], &base, &[]);
    // Assert
    assert_eq!(paths(&out.uploads), ["a.txt"]);
    assert!(out.local_deletes.is_empty());
}

#[test]
fn forgets_path_when_both_sides_deleted_it() {
    // Arrange
    let old = local("a.txt", b"1");
    let base = base_of(&[(&old, 1)]);
    // Act
    let out = plan(&[], &base, &[]);
    // Assert
    assert_eq!(out.settled, [(p("a.txt"), None)]);
}

#[test]
fn keeps_local_dir_at_path_when_it_meets_remote_file() {
    // Arrange
    let base = BaseIndex::default();
    // Act
    let out = plan(&[local_dir("x")], &base, &[remote("x", b"file", 1)]);
    // Assert
    assert_eq!(
        out.conflicts,
        [PlanConflict {
            path: p("x"),
            keep_local_at_path: true
        }]
    );
}

#[test]
fn keeps_remote_dir_at_path_when_it_meets_local_file() {
    // Arrange
    let base = BaseIndex::default();
    // Act
    let out = plan(&[local("x", b"file")], &base, &[remote_dir("x", 1)]);
    // Assert
    assert_eq!(
        out.conflicts,
        [PlanConflict {
            path: p("x"),
            keep_local_at_path: false
        }]
    );
}

#[test]
fn reports_case_collision_when_paths_differ_only_in_case() {
    // Arrange
    let base = BaseIndex::default();
    let l = local("Notes/A.txt", b"1");
    // Act
    let out = plan(&[l], &base, &[remote("notes/a.txt", b"2", 1)]);
    // Assert
    assert_eq!(
        out.case_collisions,
        [vec![p("Notes/A.txt"), p("notes/a.txt")]]
    );
    assert!(
        out.downloads.is_empty(),
        "would overwrite the sibling on a case-insensitive disk"
    );
}

#[test]
fn keeps_remote_child_when_local_deleted_its_directory() {
    // Arrange
    let d = local_dir("d");
    let base = base_of(&[(&d, 1)]);
    // Act
    let out = plan(
        &[],
        &base,
        &[remote_dir("d", 1), remote("d/new.txt", b"n", 2)],
    );
    // Assert
    assert!(out.remote_deletes.is_empty(), "{out:?}");
    assert_eq!(
        out.downloads
            .iter()
            .map(|e| e.path.as_str())
            .collect::<Vec<_>>(),
        ["d", "d/new.txt"]
    );
}

#[test]
fn keeps_local_child_when_remote_deleted_its_directory() {
    // Arrange
    let d = local_dir("d");
    let base = base_of(&[(&d, 1)]);
    // Act
    let out = plan(&[d.clone(), local("d/new.txt", b"n")], &base, &[]);
    // Assert
    assert!(out.local_deletes.is_empty(), "{out:?}");
    assert_eq!(paths(&out.uploads), ["d", "d/new.txt"]);
}

#[test]
fn orders_deletes_deepest_first_when_a_tree_goes() {
    // Arrange
    let entries = [local_dir("d"), local_dir("d/e"), local("d/e/f.txt", b"f")];
    let base = base_of(&[(&entries[0], 1), (&entries[1], 2), (&entries[2], 3)]);
    // Act
    let out = plan(&entries, &base, &[]);
    // Assert
    assert_eq!(paths(&out.local_deletes), ["d/e/f.txt", "d/e", "d"]);
}

#[test]
fn round_trips_base_index_when_serialized() {
    // Arrange
    let link = LocalEntry {
        kind: Kind::Symlink,
        target: Some("../x".into()),
        content_hash: None,
        ..local("l", b"")
    };
    let base = base_of(&[(&local("a.txt", b"1"), 1), (&link, 2)]);
    // Act
    let back = BaseIndex::from_json(&base.to_json()).unwrap();
    // Assert
    assert_eq!(back, base);
}

#[test]
fn rejects_base_index_when_json_is_hostile() {
    // Arrange
    let bad = [
        "",
        "[]",
        r#"{"v":1,"entries":[{"path":"../x"}]}"#,
        r#"{"v":9,"entries":[]}"#,
    ];
    // Act / Assert
    for b in bad {
        assert!(BaseIndex::from_json(b).is_err(), "{b}");
    }
}
