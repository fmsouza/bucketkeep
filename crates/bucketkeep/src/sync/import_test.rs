use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::{
    Change, ChangeKind, CompactOptions, EncryptionKey, MAX_FUTURE_MS, MemoryStateStore, Origin,
    Policy, PutOptions, Replica, ReplicaOptions, StateStore,
};
use crate::testing::MemoryS3;
use crate::time::FixedClock;

const T0: u64 = 1_764_400_000_000;
const DAY: u64 = 86_400_000;
const HOUR: u64 = 3_600_000;

type Rep = Replica<MemoryS3, MemoryStateStore>;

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

fn open_with(net: &Net, id: &str, opts: ReplicaOptions) -> Rep {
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

fn open(net: &Net, id: &str) -> Rep {
    open_with(net, id, ReplicaOptions::default())
}

fn cid(id: &str) -> ClientId {
    ClientId::new(id).unwrap()
}

/// Milliseconds of "tick" `n` of the old history, ten days before the import.
fn t(n: u64) -> u64 {
    T0 - 10 * DAY + n * 1_000
}

fn file(path: &str, data: &str, client: &str, tick: u64) -> ImportEntry {
    ImportEntry::file(path, data.as_bytes().to_vec(), cid(client), t(tick))
}

fn gone(path: &str, client: &str, tick: u64) -> ImportEntry {
    ImportEntry::tombstone(path, cid(client), t(tick))
}

/// A history three devices wrote, grouped by device (not by time).
fn three_devices() -> Vec<ImportEntry> {
    vec![
        file("a.txt", "p1", "phone", 1),
        file("b.txt", "p-b", "phone", 2),
        file("a.txt", "p2", "phone", 7),
        file("d.txt", "x", "phone", 1),
        file("e.txt", "e-p", "phone", 5),
        file("a.txt", "l1", "laptop", 3),
        gone("b.txt", "laptop", 8),
        file("c.txt", "l-c", "laptop", 4),
        gone("d.txt", "laptop", 2),
        gone("e.txt", "laptop", 6),
        file("a.txt", "t1", "tablet", 5),
        file("c.txt", "t-c", "tablet", 6),
        file("b.txt", "t-b2", "tablet", 9),
        file("e.txt", "e-t", "tablet", 4),
    ]
}

fn by_time(mut entries: Vec<ImportEntry>) -> Vec<ImportEntry> {
    entries.sort_by(|a, b| (a.hlc_ms, &a.original_client).cmp(&(b.hlc_ms, &b.original_client)));
    entries
}

/// What last-writer-wins says every path ends as (`None` for deleted).
fn expected(entries: &[ImportEntry]) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut best: BTreeMap<&str, &ImportEntry> = BTreeMap::new();
    for e in entries {
        let slot = best.entry(e.path.as_str()).or_insert(e);
        if (e.hlc_ms, &e.original_client) > (slot.hlc_ms, &slot.original_client) {
            *slot = e;
        }
    }
    best.into_iter()
        .map(|(p, e)| {
            let data = match &e.content {
                ImportContent::File(d) => Some(d.clone()),
                _ => None,
            };
            (p.to_string(), data)
        })
        .collect()
}

fn shown(r: &mut Rep) -> BTreeMap<String, Vec<u8>> {
    r.list("")
        .into_iter()
        .map(|e| {
            let data = r.get(e.path.as_str()).unwrap();
            (e.path.to_string(), data)
        })
        .collect()
}

fn live(expected: &BTreeMap<String, Option<Vec<u8>>>) -> BTreeMap<String, Vec<u8>> {
    expected
        .iter()
        .filter_map(|(p, d)| d.clone().map(|d| (p.clone(), d)))
        .collect()
}

fn journal_keys(net: &Net, client: &str) -> Vec<String> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(&format!(".bucketkeep/journal/{client}/")))
        .collect()
}

fn marker_keys(net: &Net) -> Vec<String> {
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(".bucketkeep/imports/"))
        .collect()
}

#[test]
fn keeps_last_writer_order_when_history_is_imported_in_time_order() {
    // Arrange
    let net = net();
    let entries = by_time(three_devices());
    let want = expected(&entries);
    let mut importer = open(&net, "importer");
    let mut other = open(&net, "other");
    // Act
    let report = importer.import("first", entries.into_iter()).unwrap();
    importer.sync().unwrap();
    other.sync().unwrap();
    // Assert
    assert_eq!(report.outcome, ImportOutcome::Imported);
    assert_eq!(report.imported, 14);
    assert_eq!(shown(&mut importer), live(&want));
    assert_eq!(shown(&mut other), live(&want));
    assert!(other.state().conflicts().is_empty());
}

#[test]
fn keeps_last_writer_order_when_history_arrives_device_by_device() {
    // Arrange
    let net = net();
    let entries = three_devices();
    let want = expected(&entries);
    let opts = || ReplicaOptions {
        prefer_edit: false,
        ..ReplicaOptions::default()
    };
    let mut importer = open_with(&net, "importer", opts());
    let mut other = open_with(&net, "other", opts());
    // Act
    importer.import("first", entries.into_iter()).unwrap();
    importer.sync().unwrap();
    other.sync().unwrap();
    // Assert
    assert_eq!(shown(&mut importer), live(&want));
    assert_eq!(shown(&mut other), live(&want));
}

#[test]
fn shows_original_times_and_clients_when_history_is_read_back() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let mut other = open(&net, "other");
    // Act
    importer
        .import("first", by_time(three_devices()).into_iter())
        .unwrap();
    other.sync().unwrap();
    let history = other.history("a.txt").unwrap();
    // Assert
    let seen: Vec<(&str, u64)> = history
        .iter()
        .map(|r| (r.client.as_str(), r.hlc.physical_ms))
        .collect();
    assert_eq!(
        seen,
        [
            ("phone", t(7)),
            ("tablet", t(5)),
            ("laptop", t(3)),
            ("phone", t(1))
        ]
    );
    assert!(history.iter().all(|r| r.mtime_ms == r.hlc.physical_ms));
    assert_eq!(other.get_revision(&history[0].rev).unwrap(), b"p2".to_vec());
}

#[test]
fn writes_one_commit_in_the_importers_journal_when_history_is_small() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    // Act
    let report = importer
        .import("first", by_time(three_devices()).into_iter())
        .unwrap();
    // Assert
    assert_eq!(report.commits, 1);
    assert_eq!(journal_keys(&net, "importer").len(), 1);
    assert!(journal_keys(&net, "phone").is_empty());
    assert_eq!(importer.pending(), 0);
}

#[test]
fn splits_into_the_fewest_commits_when_history_exceeds_the_commit_limit() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let total = MAX_REVISIONS_PER_COMMIT + 5;
    let entries = (0..total).map(|i| {
        ImportEntry::file(
            &format!("many/{i}.txt"),
            vec![1],
            cid("phone"),
            t(1) + i as u64,
        )
    });
    // Act
    let report = importer.import("big", entries).unwrap();
    // Assert
    assert_eq!(report.imported, total);
    assert_eq!(report.commits, 2);
    assert_eq!(importer.list("many").len(), total);
}

#[test]
fn does_nothing_when_import_is_run_again() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    importer
        .import("first", by_time(three_devices()).into_iter())
        .unwrap();
    let before = net.server.requests().len();
    let mut pulled = 0;
    let again = by_time(three_devices())
        .into_iter()
        .inspect(|_| pulled += 1);
    // Act
    let report = importer.import("first", again).unwrap();
    // Assert
    assert_eq!(report.outcome, ImportOutcome::AlreadyDone);
    assert_eq!(report.imported, 0);
    assert_eq!(pulled, 0, "a finished import must not read its entries");
    assert_eq!(journal_keys(&net, "importer").len(), 1);
    let writes = net.server.requests()[before..]
        .iter()
        .filter(|r| r.method == Method::Put)
        .count();
    assert_eq!(writes, 0);
}

#[test]
fn sees_import_as_done_when_another_replica_runs_it() {
    // Arrange
    let net = net();
    let mut first = open(&net, "first");
    let mut second = open(&net, "second");
    first
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    // Act
    let status = second.import_status("legacy").unwrap();
    let report = second
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    // Assert
    assert!(matches!(
        status,
        ImportStatus::Done { ref owner, imported: 14, .. } if owner == "first"
    ));
    assert_eq!(report.outcome, ImportOutcome::AlreadyDone);
    assert!(journal_keys(&net, "second").is_empty());
}

#[test]
fn reports_not_started_when_import_has_not_run() {
    // Arrange
    let net = net();
    let mut r = open(&net, "r");
    // Act
    let status = r.import_status("legacy").unwrap();
    // Assert
    assert_eq!(status, ImportStatus::NotStarted);
}

#[test]
fn ends_with_one_import_when_two_replicas_start_while_the_first_is_running() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    let entries = by_time(three_devices());
    let want = live(&expected(&entries));
    let mut b_report = None;
    let mut started = false;
    let racing = entries.into_iter().inspect(|_| {
        if !started {
            started = true;
            b_report = Some(b.import("legacy", by_time(three_devices()).into_iter()));
        }
    });
    // Act
    let a_report = a.import("legacy", racing).unwrap();
    let b_report = b_report.unwrap().unwrap();
    let b_after = b
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(a_report.outcome, ImportOutcome::Imported);
    assert!(matches!(
        b_report.outcome,
        ImportOutcome::InProgress { ref owner, .. } if owner == "a"
    ));
    assert_eq!(b_after.outcome, ImportOutcome::AlreadyDone);
    assert_eq!(shown(&mut a), want);
    assert_eq!(shown(&mut b), want);
    assert_eq!(a.state().len(), b.state().len());
    assert_eq!(a.state().len(), 14);
    assert!(a.state().conflicts().is_empty() && b.state().conflicts().is_empty());
    assert_eq!(marker_keys(&net).len(), 1);
    assert!(journal_keys(&net, "b").is_empty());
}

#[test]
fn ends_with_one_import_when_two_replicas_run_on_threads() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    let mut b = open(&net, "b");
    // Act
    let (ra, rb) = std::thread::scope(|s| {
        let ha = s.spawn(|| a.import("legacy", by_time(three_devices()).into_iter()));
        let hb = s.spawn(|| b.import("legacy", by_time(three_devices()).into_iter()));
        (ha.join().unwrap().unwrap(), hb.join().unwrap().unwrap())
    });
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    let imported = [&ra, &rb]
        .iter()
        .filter(|r| r.outcome == ImportOutcome::Imported)
        .count();
    assert_eq!(imported, 1);
    assert_eq!(a.state().len(), 14);
    assert_eq!(shown(&mut a), shown(&mut b));
    assert!(a.state().conflicts().is_empty());
    assert_eq!(
        journal_keys(&net, "a").len() + journal_keys(&net, "b").len(),
        1
    );
}

#[test]
fn leaves_the_import_to_its_owner_when_the_lease_is_still_valid() {
    // Arrange
    let net = net();
    let mut crashed = open(&net, "crashed");
    let mut other = open(&net, "other");
    let key = crashed.import_key("legacy").unwrap();
    assert!(matches!(
        crashed.claim_import(&key).unwrap(),
        Claim::Held(_)
    ));
    // Act
    let report = other
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    // Assert
    assert!(matches!(
        report.outcome,
        ImportOutcome::InProgress { ref owner, .. } if owner == "crashed"
    ));
    assert_eq!(report.imported, 0);
    assert!(other.list("").is_empty());
}

#[test]
fn takes_over_when_the_owner_crashed_and_its_lease_expired() {
    // Arrange
    let net = net();
    let mut crashed = open(&net, "crashed");
    let mut other = open(&net, "other");
    let key = crashed.import_key("legacy").unwrap();
    crashed.claim_import(&key).unwrap();
    net.clock.advance(IMPORT_LEASE_MS + 1_000);
    let entries = by_time(three_devices());
    let want = live(&expected(&entries));
    // Act
    let report = other.import("legacy", entries.into_iter()).unwrap();
    other.sync().unwrap();
    // Assert
    assert_eq!(report.outcome, ImportOutcome::Imported);
    assert_eq!(shown(&mut other), want);
    assert!(matches!(
        other.import_status("legacy").unwrap(),
        ImportStatus::Done { ref owner, .. } if owner == "other"
    ));
}

#[test]
fn resumes_without_duplicating_when_an_import_failed_midway() {
    // Arrange
    let net = net();
    let mut first = open(&net, "first");
    let mut second = open(&net, "second");
    let mut broken = by_time(three_devices());
    broken[6] = ImportEntry::file("../escape", vec![1], cid("phone"), t(3));
    // Act
    let failed = first.import("legacy", broken.into_iter());
    let report = second
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    second.sync().unwrap();
    // Assert
    assert!(failed.is_err());
    assert_eq!(report.outcome, ImportOutcome::Imported);
    assert_eq!(report.skipped, 6);
    assert_eq!(report.imported, 8);
    assert_eq!(second.state().len(), 14);
    assert_eq!(shown(&mut second), live(&expected(&three_devices())));
}

#[test]
fn skips_entries_already_present_when_the_same_content_was_imported_before() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    importer
        .import("part-one", by_time(three_devices()).into_iter().take(6))
        .unwrap();
    // Act
    let report = importer
        .import("part-two", by_time(three_devices()).into_iter())
        .unwrap();
    // Assert
    assert_eq!(report.skipped, 6);
    assert_eq!(report.imported, 8);
    assert_eq!(importer.state().len(), 14);
}

#[test]
fn skips_entry_when_the_origin_client_already_wrote_it_itself() {
    // Arrange
    let net = net();
    let mut phone = open(&net, "phone");
    phone.put("a.txt", b"p1", PutOptions::default()).unwrap();
    phone.sync().unwrap();
    let original = phone.stat("a.txt").unwrap();
    let hlc_ms = phone.history("a.txt").unwrap()[0].hlc.physical_ms;
    let mut importer = open(&net, "importer");
    let entry = ImportEntry::file("a.txt", b"p1".to_vec(), cid("phone"), hlc_ms);
    // Act
    let report = importer.import("legacy", std::iter::once(entry)).unwrap();
    // Assert
    assert_eq!(report.skipped, 1);
    assert_eq!(report.imported, 0);
    assert_eq!(importer.history("a.txt").unwrap().len(), 1);
    assert_eq!(importer.stat("a.txt").unwrap().rev, original.rev);
}

#[test]
fn caps_the_imported_clock_when_it_is_too_far_ahead_of_the_server() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let entry = ImportEntry::file("a.txt", b"x".to_vec(), cid("phone"), T0 + 40 * DAY);
    // Act
    importer.import("legacy", std::iter::once(entry)).unwrap();
    // Assert
    let rev = &importer.history("a.txt").unwrap()[0];
    assert!(rev.hlc.physical_ms <= T0 + MAX_FUTURE_MS + 5_000);
    assert!(rev.hlc.physical_ms > T0);
}

#[test]
fn advances_the_replica_clock_when_an_imported_clock_is_ahead() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let ahead = T0 + 6 * HOUR;
    let entries = [
        ImportEntry::file("a.txt", b"x".to_vec(), cid("phone"), ahead),
        ImportEntry::file("b.txt", b"y".to_vec(), cid("phone"), t(1)),
    ];
    // Act
    importer.import("legacy", entries.into_iter()).unwrap();
    importer
        .put("a.txt", b"mine", PutOptions::default())
        .unwrap();
    // Assert
    let history = importer.history("a.txt").unwrap();
    assert_eq!(history[0].client.as_str(), "importer");
    assert!(history[0].hlc > history[1].hlc);
    assert_eq!(importer.get("a.txt").unwrap(), b"mine");
}

#[test]
fn chains_entries_in_feed_order_when_they_share_client_and_clock() {
    // Arrange
    let net = net();
    let opts = ReplicaOptions {
        policy: Policy::Manual,
        ..ReplicaOptions::default()
    };
    let mut importer = open_with(&net, "importer", opts);
    let entries = [
        file("a.txt", "first", "phone", 1),
        file("a.txt", "second", "phone", 1),
    ];
    // Act
    importer.import("legacy", entries.into_iter()).unwrap();
    // Assert
    assert!(importer.conflicts().is_empty());
    assert_eq!(importer.get("a.txt").unwrap(), b"second");
    assert_eq!(importer.history("a.txt").unwrap().len(), 2);
}

#[test]
fn skips_entry_when_it_differs_only_in_modification_time() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let mut later = file("a.txt", "same", "phone", 1);
    later.mtime_ms += 5_000;
    let entries = [file("a.txt", "same", "phone", 1), later];
    // Act
    let report = importer.import("legacy", entries.into_iter()).unwrap();
    // Assert
    assert_eq!(report.imported, 1);
    assert_eq!(report.skipped, 1);
}

#[test]
fn imports_directories_symlinks_and_deletes_when_entries_have_those_kinds() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let entries = vec![
        ImportEntry {
            meta: vec![("k".into(), "v".into())],
            ..ImportEntry::dir("docs", cid("phone"), t(1))
        },
        ImportEntry::symlink("docs/link", "../a.txt", cid("phone"), t(2)),
        ImportEntry::file("gone.txt", b"x".to_vec(), cid("phone"), t(3)),
        ImportEntry::tombstone("gone.txt", cid("laptop"), t(4)),
    ];
    // Act
    importer.import("legacy", entries.into_iter()).unwrap();
    // Assert
    assert_eq!(importer.stat("docs").unwrap().kind, Kind::Dir);
    assert_eq!(
        importer.stat("docs").unwrap().meta,
        vec![("k".to_string(), "v".to_string())]
    );
    assert_eq!(
        importer.stat("docs/link").unwrap().target.as_deref(),
        Some("../a.txt")
    );
    assert!(importer.stat("gone.txt").is_none());
}

#[test]
fn stores_large_content_in_chunks_when_it_exceeds_the_inline_limit() {
    // Arrange
    let net = net();
    let opts = || ReplicaOptions {
        inline_max: 16,
        ..ReplicaOptions::default()
    };
    let mut importer = open_with(&net, "importer", opts());
    let mut other = open_with(&net, "other", opts());
    let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let entry = ImportEntry::file("big.bin", big.clone(), cid("phone"), t(1));
    // Act
    importer.import("legacy", std::iter::once(entry)).unwrap();
    other.sync().unwrap();
    // Assert
    assert_eq!(other.get("big.bin").unwrap(), big);
    let staged = net
        .server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(".bucketkeep/staged/"))
        .count();
    assert_eq!(staged, 0, "the staged marker is removed once pushed");
}

#[test]
fn keeps_the_marker_when_compaction_and_collection_run() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    importer
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    net.clock.advance(3 * DAY);
    // Act
    importer.compact(&CompactOptions::default()).unwrap();
    importer.gc(DAY).unwrap();
    importer.compact(&CompactOptions::default()).unwrap();
    // Assert
    assert_eq!(
        marker_keys(&net),
        vec![".bucketkeep/imports/legacy.json".to_string()]
    );
    assert!(matches!(
        importer.import_status("legacy").unwrap(),
        ImportStatus::Done { .. }
    ));
    assert_eq!(shown(&mut importer), live(&expected(&three_devices())));
}

#[test]
fn keeps_importing_ids_and_state_when_the_replica_restarts() {
    // Arrange
    let net = net();
    let store = MemoryStateStore::new();
    let config = || {
        Config::new(
            "importer",
            "http://127.0.0.1:9000",
            "bkt",
            Credentials::new("ak", "sk"),
        )
        .unwrap()
    };
    let mut first = Replica::open(
        S3Client::with_clock(config(), net.server.clone(), net.clock.clone()),
        ReplicaOptions::default(),
        store.clone(),
    )
    .unwrap();
    first
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    drop(first);
    // Act
    let mut again = Replica::open(
        S3Client::with_clock(config(), net.server.clone(), net.clock.clone()),
        ReplicaOptions::default(),
        store,
    )
    .unwrap();
    again.put("z.txt", b"z", PutOptions::default()).unwrap();
    again.sync().unwrap();
    // Assert
    assert_eq!(again.state().len(), 15);
    assert_eq!(journal_keys(&net, "importer").len(), 2);
}

#[test]
fn seals_the_marker_when_the_bucket_is_encrypted() {
    // Arrange
    let net = net();
    let opts = || ReplicaOptions {
        encryption: Some(EncryptionKey::from_bytes([7u8; 32])),
        ..ReplicaOptions::default()
    };
    let mut importer = open_with(&net, "importer", opts());
    let mut other = open_with(&net, "other", opts());
    // Act
    importer
        .import("legacy", by_time(three_devices()).into_iter())
        .unwrap();
    let status = other.import_status("legacy").unwrap();
    // Assert
    let raw = net
        .server
        .object("bkt", ".bucketkeep/imports/legacy.json")
        .unwrap();
    assert!(!String::from_utf8_lossy(&raw).contains("done"));
    assert!(matches!(status, ImportStatus::Done { .. }));
}

#[test]
fn rejects_import_id_when_it_could_escape_the_imports_folder() {
    // Arrange
    let net = net();
    let mut r = open(&net, "r");
    // Act / Assert
    for bad in ["", "a/b", "..", "a.b", "sp ace", &"x".repeat(129)] {
        assert!(r.import(bad, std::iter::empty()).is_err(), "{bad:?}");
        assert!(r.import_status(bad).is_err(), "{bad:?}");
    }
    assert!(marker_keys(&net).is_empty());
}

#[test]
fn writes_commits_that_older_readers_would_refuse_only_when_origins_differ() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let own = ImportEntry::file("own.txt", b"x".to_vec(), cid("importer"), t(1));
    importer.import("mine", std::iter::once(own)).unwrap();
    let foreign = ImportEntry::file("f.txt", b"x".to_vec(), cid("phone"), t(1));
    importer.import("theirs", std::iter::once(foreign)).unwrap();
    // Act
    let keys = journal_keys(&net, "importer");
    let texts: Vec<String> = keys
        .iter()
        .map(|k| String::from_utf8(net.server.object("bkt", k).unwrap()).unwrap())
        .collect();
    // Assert
    assert_eq!(texts.len(), 2);
    assert!(!texts[0].contains("\"imported\""));
    assert!(texts[1].contains("\"imported\":true"));
}

/// Counts the whole-state saves and appended records a replica makes.
#[derive(Clone, Default)]
struct CountingStore {
    inner: MemoryStateStore,
    log: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    saves: Arc<std::sync::Mutex<usize>>,
    appends: Arc<std::sync::Mutex<usize>>,
}

impl StateStore for CountingStore {
    fn load(&mut self) -> Result<Option<Vec<u8>>> {
        self.inner.load()
    }

    fn save(&mut self, bytes: &[u8]) -> Result<()> {
        *self.saves.lock().unwrap() += 1;
        self.log.lock().unwrap().clear();
        self.inner.save(bytes)
    }

    fn append(&mut self, record: &[u8]) -> Result<bool> {
        *self.appends.lock().unwrap() += 1;
        self.log.lock().unwrap().push(record.to_vec());
        Ok(true)
    }

    fn load_appended(&mut self) -> Result<Vec<Vec<u8>>> {
        Ok(self.log.lock().unwrap().clone())
    }
}

type CountedRep = Replica<MemoryS3, CountingStore>;

fn open_counting(net: &Net, id: &str) -> (CountedRep, CountingStore) {
    let store = CountingStore::default();
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let r = Replica::open(
        S3Client::with_clock(config, net.server.clone(), net.clock.clone()),
        ReplicaOptions::default(),
        store.clone(),
    )
    .unwrap();
    (r, store)
}

fn seen_changes(changes: &[Change]) -> Vec<(String, String, u64, Origin)> {
    let mut v: Vec<_> = changes
        .iter()
        .map(|c| {
            (
                c.path.to_string(),
                c.client.as_str().to_string(),
                c.hlc.physical_ms,
                c.origin,
            )
        })
        .collect();
    v.sort_by(|a, b| (&a.0, &a.1, a.2).cmp(&(&b.0, &b.1, b.2)));
    v
}

#[test]
fn reports_imported_changes_as_local_with_the_original_client_when_importing() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let start = importer.change_cursor();
    let entries = vec![
        file("a.txt", "one", "phone", 1),
        file("b.txt", "two", "laptop", 2),
    ];
    // Act
    importer.import("first", entries.into_iter()).unwrap();
    let (changes, _) = importer.changes_since(&start).unwrap();
    // Assert
    assert_eq!(
        seen_changes(&changes),
        [
            (
                "a.txt".to_string(),
                "phone".to_string(),
                t(1),
                Origin::Local
            ),
            (
                "b.txt".to_string(),
                "laptop".to_string(),
                t(2),
                Origin::Local
            ),
        ]
    );
    assert!(changes.iter().all(|c| c.kind == ChangeKind::Added));
}

#[test]
fn reports_imported_changes_as_remote_with_the_original_client_when_another_replica_pulls() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    let mut other = open(&net, "other");
    let start = other.change_cursor();
    importer
        .import(
            "first",
            vec![
                file("a.txt", "one", "phone", 1),
                file("b.txt", "two", "laptop", 2),
            ]
            .into_iter(),
        )
        .unwrap();
    // Act
    let report = other.sync().unwrap();
    let (feed, _) = other.changes_since(&start).unwrap();
    // Assert
    let want = [
        (
            "a.txt".to_string(),
            "phone".to_string(),
            t(1),
            Origin::Remote,
        ),
        (
            "b.txt".to_string(),
            "laptop".to_string(),
            t(2),
            Origin::Remote,
        ),
    ];
    assert_eq!(seen_changes(&report.changes), want);
    assert_eq!(seen_changes(&feed), want);
}

#[test]
fn adds_no_feed_entries_when_an_import_runs_again() {
    // Arrange
    let net = net();
    let mut importer = open(&net, "importer");
    importer
        .import("first", by_time(three_devices()).into_iter())
        .unwrap();
    let cursor = importer.change_cursor();
    // Act
    let again = importer
        .import("second", by_time(three_devices()).into_iter())
        .unwrap();
    // Assert
    assert_eq!(again.imported, 0);
    let (changes, next) = importer.changes_since(&cursor).unwrap();
    assert_eq!(changes, Vec::new());
    assert_eq!(next, cursor);
}

#[test]
fn saves_no_whole_state_per_entry_when_importing_many_entries() {
    // Arrange
    let net = net();
    let (mut importer, store) = open_counting(&net, "importer");
    let entries: Vec<_> = (0..20)
        .map(|i| file(&format!("f{i}.txt"), "x", "phone", i + 1))
        .collect();
    let saves_before = *store.saves.lock().unwrap();
    let appends_before = *store.appends.lock().unwrap();
    // Act
    importer.import("first", entries.into_iter()).unwrap();
    // Assert
    let saves = *store.saves.lock().unwrap() - saves_before;
    let appends = *store.appends.lock().unwrap() - appends_before;
    assert_eq!(saves, 0, "no whole-state save per entry");
    assert!(appends < 10, "{appends} appends for 20 entries");
}

#[test]
fn settles_concurrent_heads_once_when_an_import_leaves_them_and_a_resolver_is_installed() {
    // Arrange: the older laptop entry arrives after the newer phone one, so it does not
    // supersede it and both stay heads of the path.
    let net = net();
    let opts = ReplicaOptions {
        resolver: Some(Box::new(crate::sync::resolver::lww())),
        ..ReplicaOptions::default()
    };
    let mut importer = open_with(&net, "importer", opts);
    let entries = vec![
        file("a.txt", "phone-late", "phone", 7),
        file("a.txt", "laptop-early", "laptop", 3),
    ];
    importer.import("legacy", entries.into_iter()).unwrap();
    // Act
    let first = importer.sync().unwrap();
    let second = importer.sync().unwrap();
    // Assert
    assert_eq!(first.settled.len(), 1);
    assert_eq!(first.settled[0].path.as_str(), "a.txt");
    assert_eq!(first.conflicts_resolved, 1);
    assert!(second.settled.is_empty());
    assert!(importer.conflicts().is_empty());
    assert_eq!(importer.get("a.txt").unwrap(), b"phone-late");
}
