use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{BaseIndex, MemoryStateStore, Replica, ReplicaOptions};
use crate::testing::MemoryS3;
use crate::time::FixedClock;

const T0: u64 = 1_764_400_000_000;

fn tree(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("bucketkeep-fs-test-{name}"));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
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

fn replica(net: &Net, id: &str) -> Replica<MemoryS3, MemoryStateStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    )
    .unwrap()
}

fn encrypted(net: &Net, id: &str) -> Replica<MemoryS3, MemoryStateStore> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let opts = ReplicaOptions {
        encryption: Some(crate::sync::EncryptionKey::from_bytes([3u8; 32])),
        ..ReplicaOptions::default()
    };
    Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        opts,
        MemoryStateStore::new(),
    )
    .unwrap()
}

fn write(root: &Path, rel: &str, data: &[u8]) {
    let p = root.join(rel);
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::write(p, data).unwrap();
}

fn files(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for e in scan(root, &BaseIndex::default(), &ContentHasher::plain())
        .unwrap()
        .entries
    {
        if e.kind == crate::sync::Kind::File {
            out.push((
                e.path.to_string(),
                fs::read(root.join(e.path.as_str())).unwrap(),
            ));
        }
    }
    out
}

#[test]
fn scans_files_and_dirs_when_tree_is_nested() {
    // Arrange
    let root = tree("scan");
    write(&root, "a.txt", b"aa");
    write(&root, "d/e/f.bin", b"fff");
    // Act
    let s = scan(&root, &BaseIndex::default(), &ContentHasher::plain()).unwrap();
    // Assert
    let got: Vec<(&str, crate::sync::Kind, u64)> = s
        .entries
        .iter()
        .map(|e| (e.path.as_str(), e.kind, e.size))
        .collect();
    use crate::sync::Kind::{Dir, File};
    assert_eq!(
        got,
        [
            ("a.txt", File, 2),
            ("d", Dir, 0),
            ("d/e", Dir, 0),
            ("d/e/f.bin", File, 3)
        ]
    );
    assert_eq!(
        s.entries[0].content_hash.as_deref(),
        Some(crate::sync::reconcile::hash_hex(b"aa").as_str())
    );
}

#[test]
fn skips_reserved_and_temporary_names_when_scanning() {
    // Arrange
    let root = tree("skip");
    write(&root, ".bucketkeep/state.json", b"{}");
    write(&root, "d/.bk-tmp-123", b"partial");
    write(&root, "keep.txt", b"k");
    // Act
    let s = scan(&root, &BaseIndex::default(), &ContentHasher::plain()).unwrap();
    // Assert
    let got: Vec<&str> = s.entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(got, ["d", "keep.txt"]);
}

#[test]
fn reuses_base_hash_when_size_and_mtime_are_unchanged() {
    // Arrange
    let root = tree("reuse");
    write(&root, "a.txt", b"aa");
    let first = scan(&root, &BaseIndex::default(), &ContentHasher::plain())
        .unwrap()
        .entries
        .remove(0);
    let mut base = BaseIndex::default();
    let mut remembered = crate::sync::BaseEntry::of(
        &first,
        crate::sync::RevId::parse("0000000000000000000-x-1").unwrap(),
    );
    remembered.content_hash = Some("remembered".into());
    base.insert(remembered);
    // Act
    let again = scan(&root, &base, &ContentHasher::plain())
        .unwrap()
        .entries
        .remove(0);
    // Assert
    assert_eq!(again.content_hash.as_deref(), Some("remembered"));
}

#[test]
fn mirrors_tree_when_second_machine_syncs() {
    // Arrange
    let net = net();
    let (one, two) = (tree("mirror-1"), tree("mirror-2"));
    write(&one, "notes/a.md", b"hello");
    write(&one, "big.bin", &vec![7u8; 20_000]);
    let (mut a, mut b) = (replica(&net, "a"), replica(&net, "b"));
    let (mut base_a, mut base_b) = (BaseIndex::default(), BaseIndex::default());
    // Act
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    let report = sync_tree(&two, &mut b, &mut base_b).unwrap();
    // Assert
    assert_eq!(files(&two), files(&one));
    assert_eq!(report.downloaded, 3);
    assert!(sync_tree(&two, &mut b, &mut base_b).unwrap().is_noop());
}

#[test]
fn propagates_edit_and_delete_when_other_machine_changes_tree() {
    // Arrange
    let net = net();
    let (one, two) = (tree("edit-1"), tree("edit-2"));
    write(&one, "a.txt", b"1");
    write(&one, "b.txt", b"2");
    let (mut a, mut b) = (replica(&net, "a"), replica(&net, "b"));
    let (mut base_a, mut base_b) = (BaseIndex::default(), BaseIndex::default());
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    sync_tree(&two, &mut b, &mut base_b).unwrap();
    // Act
    write(&two, "a.txt", b"edited on two");
    fs::remove_file(two.join("b.txt")).unwrap();
    sync_tree(&two, &mut b, &mut base_b).unwrap();
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    // Assert
    assert_eq!(
        files(&one),
        [("a.txt".to_string(), b"edited on two".to_vec())]
    );
}

#[test]
fn keeps_both_versions_when_both_machines_edit_same_file() {
    // Arrange
    let net = net();
    let (one, two) = (tree("both-1"), tree("both-2"));
    write(&one, "a.txt", b"base");
    let (mut a, mut b) = (replica(&net, "a"), replica(&net, "b"));
    let (mut base_a, mut base_b) = (BaseIndex::default(), BaseIndex::default());
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    sync_tree(&two, &mut b, &mut base_b).unwrap();
    write(&one, "a.txt", b"from one");
    write(&two, "a.txt", b"from two");
    // Act
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    let report = sync_tree(&two, &mut b, &mut base_b).unwrap();
    sync_tree(&one, &mut a, &mut base_a).unwrap();
    // Assert
    assert_eq!(report.conflict_copies.len(), 1);
    let on_one = files(&one);
    assert_eq!(on_one, files(&two));
    let contents: Vec<&[u8]> = on_one.iter().map(|(_, d)| d.as_slice()).collect();
    assert!(
        contents.contains(&&b"from one"[..]) && contents.contains(&&b"from two"[..]),
        "{on_one:?}"
    );
}

#[test]
fn leaves_no_temporary_files_when_downloads_finish() {
    // Arrange
    let net = net();
    let (one, two) = (tree("tmp-1"), tree("tmp-2"));
    write(&one, "d/x.txt", b"x");
    let (mut a, mut b) = (replica(&net, "a"), replica(&net, "b"));
    sync_tree(&one, &mut a, &mut BaseIndex::default()).unwrap();
    // Act
    sync_tree(&two, &mut b, &mut BaseIndex::default()).unwrap();
    // Assert
    let names: Vec<String> = fs::read_dir(two.join("d"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, ["x.txt"]);
}

#[cfg(unix)]
#[test]
fn refuses_download_when_parent_is_a_symlink_out_of_the_tree() {
    // Arrange
    let net = net();
    let (two, outside) = (tree("escape-2"), tree("escape-outside"));
    let mut a = replica(&net, "a");
    a.put("d/x.txt", b"x", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    std::os::unix::fs::symlink(&outside, two.join("d")).unwrap();
    let mut b = replica(&net, "b");
    b.sync().unwrap();
    let mut base = BaseIndex::default();
    let s = scan(&two, &base, &b.content_hasher()).unwrap();
    let plan = crate::sync::reconcile::plan(&s.entries, &base, &b.list(""));
    let downloads_only = crate::sync::SyncPlan {
        downloads: plan.downloads,
        ..crate::sync::SyncPlan::default()
    };
    // Act
    let report = apply(&two, &downloads_only, &mut b, &mut base).unwrap();
    // Assert
    assert!(!outside.join("x.txt").exists());
    assert!(
        report
            .skipped
            .iter()
            .any(|(p, why)| p.as_str() == "d/x.txt" && why.contains("symlink")),
        "{report:?}"
    );
}

#[cfg(unix)]
#[test]
fn refuses_symlink_when_target_climbs_out_of_the_tree() {
    // Arrange
    let net = net();
    let two = tree("link-2");
    let mut a = replica(&net, "a");
    a.put_symlink("l", "../../etc", crate::sync::PutOptions::default())
        .unwrap();
    a.put_symlink("d/ok", "../x", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&net, "b");
    // Act
    let report = sync_tree(&two, &mut b, &mut BaseIndex::default()).unwrap();
    // Assert
    assert!(fs::symlink_metadata(two.join("l")).is_err());
    assert_eq!(fs::read_link(two.join("d/ok")).unwrap(), Path::new("../x"));
    assert!(report.skipped.iter().any(|(p, _)| p.as_str() == "l"));
}

#[cfg(unix)]
#[test]
fn refuses_symlink_when_target_climbs_back_through_another_link() {
    // Arrange
    let net = net();
    let two = tree("link-chain");
    let mut a = replica(&net, "a");
    a.put_symlink("x/up", "..", crate::sync::PutOptions::default())
        .unwrap();
    a.put_symlink("l", "x/up/../outside", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&net, "b");
    // Act
    let report = sync_tree(&two, &mut b, &mut BaseIndex::default()).unwrap();
    // Assert
    assert!(fs::symlink_metadata(two.join("l")).is_err());
    assert!(report.skipped.iter().any(|(p, _)| p.as_str() == "l"));
}

#[cfg(unix)]
#[test]
fn syncs_permission_bits_when_mode_changes() {
    // Arrange
    use std::os::unix::fs::PermissionsExt;
    let net = net();
    let (one, two) = (tree("mode-1"), tree("mode-2"));
    write(&one, "run.sh", b"#!/bin/sh");
    fs::set_permissions(one.join("run.sh"), fs::Permissions::from_mode(0o750)).unwrap();
    let (mut a, mut b) = (replica(&net, "a"), replica(&net, "b"));
    // Act
    sync_tree(&one, &mut a, &mut BaseIndex::default()).unwrap();
    sync_tree(&two, &mut b, &mut BaseIndex::default()).unwrap();
    // Assert
    let mode = fs::metadata(two.join("run.sh"))
        .unwrap()
        .permissions()
        .mode()
        & 0o7777;
    assert_eq!(mode, 0o750);
}

#[test]
fn keeps_both_remote_files_when_names_differ_only_in_case() {
    // Arrange
    let net = net();
    let two = tree("case-2");
    let mut a = replica(&net, "a");
    a.put("Readme.txt", b"upper", crate::sync::PutOptions::default())
        .unwrap();
    a.put("readme.txt", b"lower", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&net, "b");
    let mut base = BaseIndex::default();
    // Act
    sync_tree(&two, &mut b, &mut base).unwrap();
    net.clock.advance(1_000);
    sync_tree(&two, &mut b, &mut base).unwrap();
    // Assert
    a.sync().unwrap();
    let live: Vec<String> = a.list("").into_iter().map(|e| e.path.to_string()).collect();
    assert_eq!(live, ["Readme.txt", "readme.txt"]);
}

#[test]
fn leaves_local_file_alone_when_a_new_download_would_replace_it() {
    // Arrange
    let net = net();
    let two = tree("race-2");
    let mut a = replica(&net, "a");
    a.put("n.txt", b"remote", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&net, "b");
    b.sync().unwrap();
    let mut base = BaseIndex::default();
    let plan = b.reconcile(
        &scan(&two, &base, &b.content_hasher()).unwrap().entries,
        &base,
    );
    write(&two, "n.txt", b"local, written after the scan");
    // Act
    let report = apply(&two, &plan, &mut b, &mut base).unwrap();
    // Assert
    assert_eq!(
        fs::read(two.join("n.txt")).unwrap(),
        b"local, written after the scan"
    );
    assert!(report.skipped.iter().any(|(p, _)| p.as_str() == "n.txt"));
    assert!(base.get(&LogicalPath::new("n.txt").unwrap()).is_none());
}

#[test]
fn keeps_existing_file_when_a_conflict_copy_name_is_taken() {
    // Arrange
    let net = net();
    let two = tree("copy-taken");
    let mut a = replica(&net, "a");
    let mut b = replica(&net, "b");
    let mut base = BaseIndex::default();
    a.put("f.txt", b"base", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    sync_tree(&two, &mut b, &mut base).unwrap();
    write(&two, "f.txt", b"local edit");
    a.put("f.txt", b"remote edit", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let taken = crate::sync::conflict_copy_name(
        &LogicalPath::new("f.txt").unwrap(),
        b.client_id(),
        crate::sync::Hlc {
            physical_ms: T0,
            logical: 0,
        },
    )
    .unwrap();
    write(&two, taken.as_str(), b"earlier copy");
    // Act
    sync_tree(&two, &mut b, &mut base).unwrap();
    // Assert
    let all = files(&two);
    assert!(
        all.contains(&(taken.to_string(), b"earlier copy".to_vec())),
        "{all:?}"
    );
    assert!(all.iter().any(|(_, d)| d == b"local edit"), "{all:?}");
    assert_eq!(fs::read(two.join("f.txt")).unwrap(), b"remote edit");
}

#[test]
fn settles_identical_files_when_seeding_an_encrypted_tree() {
    // Arrange
    let net = net();
    let (one, two) = (tree("seed-enc-1"), tree("seed-enc-2"));
    write(&one, "f.txt", b"same");
    write(&two, "f.txt", b"same");
    let mut a = encrypted(&net, "a");
    sync_tree(&one, &mut a, &mut BaseIndex::default()).unwrap();
    let mut b = encrypted(&net, "b");
    let mut base = BaseIndex::default();
    // Act
    let first = sync_tree(&two, &mut b, &mut base).unwrap();
    let second = sync_tree(&two, &mut b, &mut base).unwrap();
    // Assert
    assert!(first.conflict_copies.is_empty(), "{first:?}");
    assert!(second.is_noop(), "{second:?}");
    assert_eq!(files(&two), [("f.txt".to_string(), b"same".to_vec())]);
}

#[test]
fn rejects_name_when_windows_reserves_it() {
    // Arrange
    let reserved = [
        "CON",
        "nul",
        "Nul.txt",
        "com1",
        "LPT9.tar.gz",
        "aux ",
        "a<b",
        "tab\there",
        "x.",
    ];
    let fine = [
        "console",
        "nullable.txt",
        "com10",
        "lpt",
        "readme.md",
        "a b",
    ];
    // Act / Assert
    for name in reserved {
        assert!(!windows_safe_segment(name), "{name:?}");
    }
    for name in fine {
        assert!(windows_safe_segment(name), "{name:?}");
    }
}

#[test]
fn leaves_remote_file_alone_when_its_name_is_a_temporary_name() {
    // Arrange
    let net = net();
    let two = tree("temp-name");
    let name = format!("{TEMP_PREFIX}keep.txt");
    let mut a = replica(&net, "a");
    a.put(&name, b"x", crate::sync::PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&net, "b");
    let mut base = BaseIndex::default();
    // Act
    let first = sync_tree(&two, &mut b, &mut base).unwrap();
    sync_tree(&two, &mut b, &mut base).unwrap();
    // Assert
    a.sync().unwrap();
    assert!(a.stat(&name).is_some());
    assert!(first.skipped.iter().any(|(p, _)| p.as_str() == name));
}
