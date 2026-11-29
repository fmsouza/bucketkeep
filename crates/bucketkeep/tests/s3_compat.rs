//! Runs the client and the sync engine against a real S3-compatible server.
//!
//! Skipped unless `BUCKETKEEP_S3_ENDPOINT` is set (CI starts a server in a container), with
//! `BUCKETKEEP_S3_ACCESS_KEY`, `BUCKETKEEP_S3_SECRET_KEY` and optionally `BUCKETKEEP_S3_REGION`.
//! Each test works in a bucket of its own.
#![allow(
    clippy::unwrap_used,
    reason = "test helpers fail the test on any error"
)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bucketkeep::adapter::{DirBackend, S3Adapter};
use bucketkeep::http::{HttpRequest, Method, StdTransport, StdTransportOptions, Transport, Url};
use bucketkeep::s3::{
    Config, CopyObject, Credentials, GetObject, PutObject, S3Client, UploadOptions,
};
use bucketkeep::sync::{
    ChunkParams, ClientId, CompactOptions, EncryptionKey, ImportEntry, ImportOutcome,
    MemoryStateStore, Policy, PutOptions, Replica, ReplicaOptions,
};
use bucketkeep::time::{Clock, SystemClock};
use bucketkeep::{CancelToken, Phase, ProgressEvent};

struct Server {
    endpoint: String,
    credentials: Credentials,
    region: Option<String>,
}

fn server() -> Option<Server> {
    let var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    Some(Server {
        endpoint: var("BUCKETKEEP_S3_ENDPOINT")?,
        credentials: Credentials::new(
            var("BUCKETKEEP_S3_ACCESS_KEY")?,
            var("BUCKETKEEP_S3_SECRET_KEY")?,
        ),
        region: var("BUCKETKEEP_S3_REGION"),
    })
}

fn bucket_name() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    format!(
        "bk-it-{}-{}",
        SystemClock.now_ms(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn client(s: &Server, client_id: &str, bucket: &str) -> S3Client<StdTransport> {
    let mut config = Config::new(client_id, &s.endpoint, bucket, s.credentials.clone()).unwrap();
    if let Some(r) = &s.region {
        config = config.with_region(r.as_str());
    }
    S3Client::new(config, StdTransport::new(StdTransportOptions::default()))
}

fn fresh_bucket(s: &Server) -> String {
    let name = bucket_name();
    client(s, "setup", &name).create_bucket(&name).unwrap();
    name
}

fn replica(
    s: &Server,
    id: &str,
    bucket: &str,
    opts: ReplicaOptions,
) -> Replica<StdTransport, MemoryStateStore> {
    Replica::open(client(s, id, bucket), opts, MemoryStateStore::new()).unwrap()
}

fn bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
        .collect()
}

#[test]
fn round_trips_objects_when_server_is_s3_compatible() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let mut c = client(&s, "objects", &bucket);
    let key = "dir/a b+ç~.txt";
    // Act
    c.put_object(PutObject::new(key, b"hello".to_vec()))
        .unwrap();
    let got = c.get_object(GetObject::new(key)).unwrap();
    let head = c.head_object(key).unwrap();
    let listed = c.list_all("dir/", None).unwrap();
    c.copy_object(CopyObject {
        source_key: key.into(),
        dest_key: "copy.txt".into(),
        ..CopyObject::default()
    })
    .unwrap();
    let copied = c.get_object(GetObject::new("copy.txt")).unwrap();
    c.delete_object(key, None).unwrap();
    let gone = c.head_object(key).unwrap();
    // Assert
    assert_eq!(got.body, b"hello");
    assert_eq!(head.map(|h| h.content_length), Some(5));
    assert_eq!(
        listed.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(),
        [key]
    );
    assert_eq!(copied.body, b"hello");
    assert!(gone.is_none());
}

#[test]
fn uploads_in_parts_when_body_exceeds_part_size() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let mut c = client(&s, "multipart", &bucket);
    let body = bytes(11 * 1024 * 1024, 7);
    let opts = UploadOptions {
        part_size: 5 * 1024 * 1024,
        ..UploadOptions::default()
    };
    // Act
    c.upload("big.bin", &body, &opts).unwrap();
    let got = c.get_object(GetObject::new("big.bin")).unwrap();
    // Assert
    assert_eq!(got.body.len(), body.len());
    assert!(got.body == body);
}

#[test]
fn serves_presigned_url_when_fetched_without_credentials() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let mut c = client(&s, "presign", &bucket);
    c.put_object(PutObject::new("p.txt", b"shared".to_vec()))
        .unwrap();
    // Act
    let url = c.presign(Method::Get, "p.txt", 300).unwrap();
    let resp = StdTransport::new(StdTransportOptions::default())
        .send(&HttpRequest::new(Method::Get, Url::parse(&url).unwrap()))
        .unwrap();
    // Assert
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"shared");
}

#[test]
fn converges_two_replicas_when_server_is_s3_compatible() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let opts = || ReplicaOptions {
        policy: Policy::KeepBoth,
        inline_max: 64,
        ..ReplicaOptions::default()
    };
    let mut a = replica(&s, "a", &bucket, opts());
    let mut b = replica(&s, "b", &bucket, opts());
    let big = bytes(300_000, 3);
    a.put("docs/big.bin", &big, PutOptions::default()).unwrap();
    a.put("docs/shared.txt", b"base", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    // Act
    a.put("docs/shared.txt", b"from a", PutOptions::default())
        .unwrap();
    b.put("docs/shared.txt", b"from b", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    b.sync().unwrap();
    a.compact(&CompactOptions::default()).unwrap();
    // Assert
    assert_eq!(b.get("docs/big.bin").unwrap(), big);
    let names = |r: &Replica<StdTransport, MemoryStateStore>| {
        r.list("docs")
            .into_iter()
            .map(|e| e.path.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&a), names(&b));
    assert_eq!(names(&a).len(), 3, "{:?}", names(&a));
    assert!(a.conflicts().is_empty() && b.conflicts().is_empty());
}

#[test]
fn reads_back_encrypted_data_when_another_replica_has_the_key() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let opts = || ReplicaOptions {
        encryption: Some(EncryptionKey::from_bytes([5u8; 32])),
        ..ReplicaOptions::default()
    };
    let mut a = replica(&s, "a", &bucket, opts());
    // Act
    a.put("secret/plan.txt", b"top secret", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let mut b = replica(&s, "b", &bucket, opts());
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("secret/plan.txt").unwrap(), b"top secret");
    let keys = client(&s, "probe", &bucket).list_all("", None).unwrap();
    assert!(keys.iter().all(|o| !o.key.contains("secret")));
}

#[test]
fn imports_history_once_when_two_replicas_race_on_a_real_server() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let entries = || {
        (0..40u64).map(|i| {
            let device = ["phone", "laptop", "tablet"][(i % 3) as usize];
            ImportEntry::file(
                &format!("old/{}.txt", i % 10),
                format!("v{i}").into_bytes(),
                ClientId::new(device).unwrap(),
                1_600_000_000_000 + i * 1_000,
            )
        })
    };
    let mut a = replica(&s, "a", &bucket, ReplicaOptions::default());
    let mut b = replica(&s, "b", &bucket, ReplicaOptions::default());
    // Act
    let (ra, rb) = std::thread::scope(|scope| {
        let ha = scope.spawn(|| a.import("legacy", entries()).unwrap());
        let hb = scope.spawn(|| b.import("legacy", entries()).unwrap());
        (ha.join().unwrap(), hb.join().unwrap())
    });
    a.sync().unwrap();
    b.sync().unwrap();
    // Assert
    let ran = [&ra, &rb]
        .iter()
        .filter(|r| r.outcome == ImportOutcome::Imported)
        .count();
    assert_eq!(ran, 1);
    assert_eq!(a.get("old/9.txt").unwrap(), b"v39");
    assert_eq!(b.get("old/9.txt").unwrap(), b"v39");
    assert_eq!(a.state().len(), 40);
    assert_eq!(b.state().len(), 40);
    assert!(a.state().conflicts().is_empty());
}

/// Every file under `dir` as (key, bytes), keys with `/` separators.
fn files_of(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![(dir.to_path_buf(), String::new())];
    while let Some((d, rel)) = stack.pop() {
        for item in std::fs::read_dir(&d).unwrap() {
            let item = item.unwrap();
            let name = item.file_name().into_string().unwrap();
            if item.file_type().unwrap().is_dir() {
                stack.push((item.path(), format!("{rel}{name}/")));
            } else {
                out.push((format!("{rel}{name}"), std::fs::read(item.path()).unwrap()));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn continues_a_folder_replica_when_its_objects_are_copied_to_a_real_server() {
    // Arrange: a replica that lives in a folder, behind the S3 adapter.
    let Some(s) = server() else { return };
    let folder = std::env::temp_dir().join(format!("bucketkeep-{}", bucket_name()));
    let adapter = S3Adapter::with_backend(DirBackend::new(&folder).unwrap(), Arc::new(SystemClock));
    adapter.create_bucket("local");
    let local = |id: &str| {
        let config = Config::new(id, "http://127.0.0.1:9", "local", s.credentials.clone()).unwrap();
        S3Client::new(config, adapter.clone())
    };
    let opts = || ReplicaOptions {
        inline_max: 64,
        ..ReplicaOptions::default()
    };
    let mut a = Replica::open(local("a"), opts(), MemoryStateStore::new()).unwrap();
    let big = bytes(300_000, 9);
    a.put("docs/big.bin", &big, PutOptions::default()).unwrap();
    a.put("docs/a b+ç$.txt", b"folder", PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    // Act: copy every object, byte for byte, to a bucket on the real server (what
    // `mc mirror` does with the folder), then open a replica there and carry on.
    let bucket = fresh_bucket(&s);
    let mut mirror = client(&s, "mirror", &bucket);
    let copied = files_of(&folder.join("local"));
    for (key, body) in &copied {
        mirror
            .put_object(PutObject::new(key.as_str(), body.clone()))
            .unwrap();
    }
    let mut b = replica(&s, "b", &bucket, opts());
    b.sync().unwrap();
    b.put("docs/more.txt", b"on s3", PutOptions::default())
        .unwrap();
    b.sync().unwrap();
    // Assert
    let remote = client(&s, "probe", &bucket).list_all("", None).unwrap();
    let mut remote_keys: Vec<&str> = remote.iter().map(|o| o.key.as_str()).collect();
    remote_keys.sort_unstable();
    let local_keys: Vec<&str> = copied.iter().map(|(k, _)| k.as_str()).collect();
    assert!(local_keys.iter().all(|k| remote_keys.contains(k)));
    assert_eq!(b.get("docs/big.bin").unwrap(), big);
    assert_eq!(b.get("docs/a b+ç$.txt").unwrap(), b"folder");
    assert_eq!(b.get("docs/more.txt").unwrap(), b"on s3");
    assert!(b.state().conflicts().is_empty());
    let _ = std::fs::remove_dir_all(&folder);
}

#[test]
fn streams_a_file_with_progress_when_server_is_s3_compatible() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let steps = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&steps);
    let opts = ReplicaOptions {
        chunk_params: ChunkParams {
            min: 64 * 1024,
            avg: 256 * 1024,
            max: 512 * 1024,
        },
        ..ReplicaOptions::default()
    }
    .with_progress(Arc::new(move |e: &ProgressEvent| {
        if e.op == "put_reader" {
            sink.lock().unwrap().push(e.done);
        }
    }));
    let mut a = replica(&s, "a", &bucket, opts);
    let big = bytes(3_000_000, 9);
    // Act
    a.put_reader(
        "videos/big.bin",
        &mut &big[..],
        big.len() as u64,
        PutOptions::default(),
    )
    .unwrap();
    a.sync().unwrap();
    let mut out = Vec::new();
    let mut b = replica(&s, "b", &bucket, ReplicaOptions::default());
    b.sync().unwrap();
    b.get_to("videos/big.bin", &mut out).unwrap();
    // Assert
    assert_eq!(out, big);
    let steps = steps.lock().unwrap();
    assert_eq!(steps.first(), Some(&0));
    assert_eq!(steps.last(), Some(&(big.len() as u64)));
    assert!(steps.len() > 2, "{steps:?}");
}

#[test]
fn resumes_without_duplicating_commits_when_a_sync_is_cancelled() {
    // Arrange
    let Some(s) = server() else { return };
    let bucket = fresh_bucket(&s);
    let cancel = CancelToken::new();
    let raiser = cancel.clone();
    // Once: the app that cancelled lets the retry run.
    let fired = AtomicBool::new(false);
    let opts = ReplicaOptions::default()
        .with_cancel(cancel.clone())
        .with_progress(Arc::new(move |e: &ProgressEvent| {
            if e.phase == Phase::PushCommit
                && e.done == 0
                && e.path.contains("/journal/")
                && !fired.swap(true, Ordering::SeqCst)
            {
                raiser.cancel();
            }
        }));
    let mut a = replica(&s, "a", &bucket, opts);
    a.put("note.txt", b"hello", PutOptions::default()).unwrap();
    // Act
    let stopped = a.sync();
    cancel.reset();
    let resumed = a.sync();
    let again = a.sync();
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(bucketkeep::Error::Cancelled));
    assert!(resumed.is_ok() && again.is_ok(), "{resumed:?} / {again:?}");
    let journal = client(&s, "probe", &bucket)
        .list_all(".bucketkeep/journal/a/", None)
        .unwrap();
    assert_eq!(journal.len(), 1);
}
