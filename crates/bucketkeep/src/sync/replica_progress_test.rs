//! Progress, cancellation and bounded-memory content on a replica.

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use super::*;
use crate::http::Method;
use crate::s3::{Config, Credentials, S3Client};
use crate::sync::maintenance::MIN_GC_GRACE_MS;
use crate::sync::{ChunkParams, CompactOptions, ContentHasher, MemoryStateStore};
use crate::testing::MemoryS3;
use crate::time::FixedClock;
use crate::{CallOptions, CancelToken, Phase, Progress, ProgressEvent};

const T0: u64 = 1_764_400_000_000;

type Rep = Replica<MemoryS3, MemoryStateStore>;
type Events = Arc<Mutex<Vec<ProgressEvent>>>;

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

fn s3(net: &Net, id: &str) -> S3Client<MemoryS3> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    S3Client::with_clock(config, net.server.clone(), net.clock.clone())
}

fn open_with(net: &Net, id: &str, opts: ReplicaOptions) -> Rep {
    Replica::open(s3(net, id), opts, MemoryStateStore::new()).unwrap()
}

fn open(net: &Net, id: &str) -> Rep {
    open_with(net, id, ReplicaOptions::default())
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

/// A receiver that records every event and also runs `hook` on it.
fn tap(hook: impl Fn(&ProgressEvent) + Send + Sync + 'static) -> (Events, Arc<dyn Progress>) {
    let events: Events = Arc::default();
    let sink = Arc::clone(&events);
    let progress = Arc::new(move |e: &ProgressEvent| {
        hook(e);
        if let Ok(mut v) = sink.lock() {
            v.push(e.clone());
        }
    });
    (events, progress)
}

fn shape(events: &Events, op: &str, path: &str) -> Vec<(Phase, u64, Option<u64>)> {
    events
        .lock()
        .unwrap()
        .iter()
        .filter(|e| e.op == op && e.path == path)
        .map(|e| (e.phase, e.done, e.total))
        .collect()
}

fn journal_keys(net: &Net, client: &str) -> Vec<String> {
    let prefix = format!(".bucketkeep/journal/{client}/");
    net.server
        .keys("bkt")
        .into_iter()
        .filter(|k| k.starts_with(&prefix))
        .collect()
}

fn blob_puts(net: &Net) -> usize {
    net.server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Put && r.path.contains("/.bucketkeep/blobs/"))
        .count()
}

fn raise_when(
    cancel: &CancelToken,
    when: impl Fn(&ProgressEvent) -> bool + Send + Sync + 'static,
) -> (Events, Arc<dyn Progress>) {
    let cancel = cancel.clone();
    let fired = AtomicBool::new(false);
    tap(move |e| {
        // Once: the app that cancelled lets the retry run.
        if when(e) && !fired.swap(true, Ordering::SeqCst) {
            cancel.cancel();
        }
    })
}

#[test]
fn reports_zero_to_total_when_a_3_kib_file_is_put() {
    // Arrange
    let net = net();
    let (events, progress) = tap(|_| {});
    let mut r = open_with(&net, "a", ReplicaOptions::default().with_progress(progress));
    // Act
    r.put("photo.raw", &bytes(3072, 1), PutOptions::default())
        .unwrap();
    // Assert
    assert_eq!(
        shape(&events, "put", "photo.raw"),
        [
            (Phase::Upload, 0, Some(3072)),
            (Phase::Upload, 3072, Some(3072))
        ]
    );
}

#[test]
fn reports_each_chunk_when_a_large_file_is_put_and_got() {
    // Arrange
    let net = net();
    let (events, progress) = tap(|_| {});
    let mut r = open_with(&net, "a", small_chunks().with_progress(progress));
    let data = bytes(10_000, 2);
    // Act
    r.put("big", &data, PutOptions::default()).unwrap();
    let back = r.get("big").unwrap();
    // Assert
    assert_eq!(back, data);
    for op in ["put", "get"] {
        let seen = shape(&events, op, "big");
        let dones: Vec<u64> = seen.iter().map(|s| s.1).collect();
        assert_eq!(dones.first(), Some(&0), "{op}");
        assert_eq!(dones.last(), Some(&10_000), "{op}");
        assert!(dones.len() >= 10, "{op} reported {} steps", dones.len());
        assert!(dones.windows(2).all(|w| w[0] < w[1]), "{op}");
        assert!(seen.iter().all(|s| s.2 == Some(10_000)), "{op}");
    }
}

/// What a case needs from the replica it runs on.
struct Fixture {
    rev: RevId,
}

type Case = Box<dyn Fn(&mut Rep, &Fixture, &mut dyn FnMut()) -> crate::Result<()>>;

/// Every `Replica` method that works on the bucket or on staged changes. Each case calls `arm`
/// right before the method under test.
fn every_method() -> Vec<(&'static str, Case)> {
    fn case(
        name: &'static str,
        f: impl Fn(&mut Rep, &Fixture, &mut dyn FnMut()) -> crate::Result<()> + 'static,
    ) -> (&'static str, Case) {
        (name, Box::new(f))
    }
    let opts = PutOptions::default;
    vec![
        case("put", move |r, _, arm| {
            arm();
            r.put("n", b"x", opts()).map(|_| ())
        }),
        case("put_reader", move |r, _, arm| {
            arm();
            r.put_reader("n", &mut &b"x"[..], 1, opts()).map(|_| ())
        }),
        case("put_many", move |r, _, arm| {
            arm();
            r.put_many(&[("n", b"x", opts())]).map(|_| ())
        }),
        case("batch", move |r, _, arm| {
            arm();
            r.batch(|b| b.put("n", b"x", opts())).map(|_| ())
        }),
        case("put_dir", move |r, _, arm| {
            arm();
            r.put_dir("d", opts()).map(|_| ())
        }),
        case("put_symlink", move |r, _, arm| {
            arm();
            r.put_symlink("l", "f", opts()).map(|_| ())
        }),
        case("get", |r, _, arm| {
            arm();
            r.get("f").map(|_| ())
        }),
        case("get_to", |r, _, arm| {
            arm();
            r.get_to("f", &mut Vec::new()).map(|_| ())
        }),
        case("get_revision", |r, fx, arm| {
            arm();
            r.get_revision(&fx.rev).map(|_| ())
        }),
        case("get_revision_to", |r, fx, arm| {
            arm();
            r.get_revision_to(&fx.rev, &mut Vec::new()).map(|_| ())
        }),
        case("delete", |r, _, arm| {
            arm();
            r.delete("g")
        }),
        case("rename", |r, _, arm| {
            arm();
            r.rename("g", "h")
        }),
        case("restore", |r, fx, arm| {
            arm();
            r.restore("g", &fx.rev).map(|_| ())
        }),
        case("resolve", |r, _, arm| {
            arm();
            match r.resolve("f", Choice::KeepBoth) {
                Err(Error::InvalidInput { .. }) => Ok(()),
                other => other,
            }
        }),
        case("pull", |r, _, arm| {
            arm();
            r.pull().map(|_| ())
        }),
        case("push", |r, _, arm| {
            arm();
            r.push().map(|_| ())
        }),
        case("sync", |r, _, arm| {
            arm();
            r.sync().map(|_| ())
        }),
        case("compact", |r, _, arm| {
            arm();
            r.compact(&CompactOptions::default()).map(|_| ())
        }),
        case("gc", |r, _, arm| {
            arm();
            r.gc(MIN_GC_GRACE_MS).map(|_| ())
        }),
        case("clients", |r, _, arm| {
            arm();
            r.clients().map(|_| ())
        }),
        case("forget_client", |r, _, arm| {
            arm();
            r.forget_client()
        }),
        case("import", |r, _, arm| {
            arm();
            r.import("legacy", std::iter::empty()).map(|_| ())
        }),
        case("import_status", |r, _, arm| {
            arm();
            r.import_status("legacy").map(|_| ())
        }),
        case("acquire_lease", |r, _, arm| {
            arm();
            r.acquire_lease("job", 60_000).map(|_| ())
        }),
        case("release_lease", |r, _, arm| {
            let lease = r.acquire_lease("job", 60_000)?;
            arm();
            r.release_lease(lease)
        }),
    ]
}

/// A replica holding a chunked file `f` and a small one `g`, both pushed.
fn fixture(net: &Net, opts: ReplicaOptions) -> (Rep, Fixture) {
    let mut r = open_with(net, "a", opts);
    r.put("f", &bytes(500, 7), PutOptions::default()).unwrap();
    let rev = r.put("g", b"tiny", PutOptions::default()).unwrap();
    r.sync().unwrap();
    (r, Fixture { rev })
}

#[test]
fn reports_progress_when_any_method_runs_with_a_receiver() {
    // Arrange / Act
    let mut silent = Vec::new();
    for (name, run) in every_method() {
        let net = net();
        let (events, progress) = tap(|_| {});
        let (mut r, fx) = fixture(&net, small_chunks().with_progress(progress));
        let mut arm = || events.lock().unwrap().clear();
        let _ = run(&mut r, &fx, &mut arm);
        if events.lock().unwrap().is_empty() {
            silent.push(name);
        }
    }
    // Assert
    assert_eq!(silent, Vec::<&str>::new());
}

#[test]
fn returns_cancelled_when_token_is_raised_before_any_method_starts() {
    // Arrange / Act
    let mut wrong = Vec::new();
    for (name, run) in every_method() {
        let net = net();
        let cancel = CancelToken::new();
        let (mut r, fx) = fixture(&net, small_chunks().with_cancel(cancel.clone()));
        let before = std::cell::Cell::new(0);
        let mut arm = || {
            before.set(net.server.requests().len());
            cancel.cancel();
        };
        let out = run(&mut r, &fx, &mut arm);
        let quiet = net.server.requests().len() == before.get();
        if out != Err(crate::Error::Cancelled) || !quiet {
            wrong.push(name);
        }
    }
    // Assert
    assert_eq!(wrong, Vec::<&str>::new());
}

/// Pseudo-random bytes that fail the read that gets more than `window` bytes ahead of what the
/// upload has reported done.
struct Stream {
    left: u64,
    read: u64,
    window: u64,
    done: Arc<AtomicU64>,
    prng: crate::rand::SplitMix64,
    hasher: ContentHasher,
    zeros: bool,
}

impl Stream {
    fn new(len: u64, window: u64, done: Arc<AtomicU64>, zeros: bool) -> Self {
        Self {
            left: len,
            read: 0,
            window,
            done,
            prng: crate::rand::SplitMix64::new(11),
            hasher: ContentHasher::plain(),
            zeros,
        }
    }
}

impl Read for Stream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let ahead = self.read - self.done.load(Ordering::SeqCst);
        if ahead > self.window {
            return Err(std::io::Error::other(format!(
                "read {ahead} bytes ahead of the upload; the window is {}",
                self.window
            )));
        }
        let n = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        for b in &mut buf[..n] {
            *b = if self.zeros {
                0
            } else {
                self.prng.next_u64() as u8
            };
        }
        self.hasher.update(&buf[..n]);
        self.left -= n as u64;
        self.read += n as u64;
        Ok(n)
    }
}

/// Counts and hashes what it is given, remembering the largest single write.
struct Sink {
    hasher: ContentHasher,
    written: u64,
    largest: usize,
    writes: usize,
}

impl Sink {
    fn new() -> Self {
        Self {
            hasher: ContentHasher::plain(),
            written: 0,
            largest: 0,
            writes: 0,
        }
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.hasher.update(buf);
        self.written += buf.len() as u64;
        self.largest = self.largest.max(buf.len());
        self.writes += 1;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Stream `len` bytes in with `put_reader` and out with `get_to`, checking memory stays within
/// `window` bytes of the transfer and every chunk is reported.
fn stream_round_trip(len: u64, params: ChunkParams, window: u64, zeros: bool) -> Vec<String> {
    // Arrange
    let net = net();
    let uploaded = Arc::new(AtomicU64::new(0));
    let tracker = Arc::clone(&uploaded);
    let (events, progress) = tap(move |e| {
        if e.phase == Phase::Upload && e.op == "put_reader" {
            tracker.store(e.done, Ordering::SeqCst);
        }
    });
    let mut r = open_with(
        &net,
        "a",
        ReplicaOptions {
            chunk_params: params,
            ..ReplicaOptions::default()
        }
        .with_progress(progress),
    );
    let mut stream = Stream::new(len, window, uploaded, zeros);
    // Act
    r.put_reader("big", &mut stream, len, PutOptions::default())
        .unwrap();
    let mut sink = Sink::new();
    let got = r.get_to("big", &mut sink).unwrap();
    let want = stream.hasher.finish();
    let mut problems = Vec::new();
    let mut check = |ok: bool, what: String| {
        if !ok {
            problems.push(what);
        }
    };
    check(got == len, format!("get_to returned {got}"));
    check(sink.written == len, format!("sink got {}", sink.written));
    check(sink.hasher.finish() == want, "sink content differs".into());
    check(
        r.stat("big").and_then(|e| e.content_hash) == Some(want),
        "recorded hash differs".into(),
    );
    check(
        sink.largest <= params.max,
        format!("wrote {} at once", sink.largest),
    );
    let min_steps = usize::try_from(len / params.max as u64).unwrap_or(usize::MAX);
    for (name, op, phase) in [
        ("up", "put_reader", Phase::Upload),
        ("down", "get_to", Phase::Download),
    ] {
        let seen = shape(&events, op, "big");
        check(
            seen.len() > min_steps,
            format!("{name}: {} steps", seen.len()),
        );
        check(
            seen.first() == Some(&(phase, 0, Some(len))),
            format!("{name}: first {:?}", seen.first()),
        );
        check(
            seen.last() == Some(&(phase, len, Some(len))),
            format!("{name}: last {:?}", seen.last()),
        );
    }
    problems
}

#[test]
fn streams_content_through_a_bounded_window_when_put_reader_and_get_to_run() {
    // Arrange
    let params = ChunkParams {
        min: 1024,
        avg: 4096,
        max: 16_384,
    };
    // Act: 6 MiB through a window of two chunk sizes.
    let problems = stream_round_trip(6 * 1024 * 1024, params, 2 * params.max as u64, false);
    // Assert
    assert_eq!(problems, Vec::<String>::new());
}

#[test]
#[ignore = "streams a gibibyte; run with `cargo test --release -- --ignored`"]
fn streams_a_gibibyte_through_a_bounded_window_when_put_reader_and_get_to_run() {
    // Arrange
    let params = ChunkParams::default();
    // Act: zeros dedupe to one blob, so the in-memory bucket stays small.
    let problems = stream_round_trip(1 << 30, params, 2 * params.max as u64, true);
    // Assert
    assert_eq!(problems, Vec::<String>::new());
}

#[test]
fn fails_when_the_reader_ends_before_the_length_it_was_given() {
    // Arrange
    let net = net();
    let mut r = open_with(&net, "a", small_chunks());
    // Act
    let out = r.put_reader("f", &mut &bytes(100, 1)[..], 200, PutOptions::default());
    // Assert
    assert!(matches!(out, Err(Error::InvalidInput { .. })), "{out:?}");
    assert_eq!(r.pending(), 0);
}

#[test]
fn stops_before_the_next_request_and_resumes_when_token_is_raised_mid_upload() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let seen_at_cancel = Arc::new(AtomicU64::new(0));
    let steps = Arc::new(AtomicU64::new(0));
    let (server, mark, counter) = (
        net.server.clone(),
        Arc::clone(&seen_at_cancel),
        Arc::clone(&steps),
    );
    let (_events, progress) = raise_when(&cancel, move |e| {
        let third = e.phase == Phase::Upload && e.done > 0 && {
            counter.fetch_add(1, Ordering::SeqCst) == 2
        };
        if third {
            mark.store(server.requests().len() as u64, Ordering::SeqCst);
        }
        third
    });
    let mut r = open_with(
        &net,
        "a",
        small_chunks()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    let data = bytes(8_000, 3);
    // Act
    let out = r.put("big", &data, PutOptions::default());
    let after = net.server.requests().len() as u64;
    let first_run_blobs = blob_puts(&net);
    cancel.reset();
    let resumed = r.put("big", &data, PutOptions::default());
    // Assert
    assert_eq!(out, Err(Error::Cancelled));
    assert_eq!(after, seen_at_cancel.load(Ordering::SeqCst));
    assert_eq!(r.pending(), 1);
    let rev = resumed.unwrap();
    let chunks = r.state().get(&rev).unwrap().chunks.len();
    assert!(blob_puts(&net) - first_run_blobs < chunks, "chunks reused");
    assert_eq!(r.get("big").unwrap(), data);
}

#[test]
fn leaves_nothing_staged_when_an_upload_is_cancelled() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| e.phase == Phase::Upload && e.done > 0);
    let mut r = open_with(
        &net,
        "a",
        small_chunks().with_cancel(cancel).with_progress(progress),
    );
    // Act
    let out = r.put("big", &bytes(8_000, 3), PutOptions::default());
    // Assert
    assert_eq!(out, Err(Error::Cancelled));
    assert_eq!(r.pending(), 0);
    assert!(r.stat("big").is_none());
}

#[test]
fn completes_the_pull_without_rereading_when_token_is_raised_mid_pull() {
    // Arrange
    let net = net();
    let mut a = open(&net, "a");
    for name in ["one", "two", "three"] {
        a.put(name, name.as_bytes(), PutOptions::default()).unwrap();
        a.sync().unwrap();
    }
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| {
        e.phase == Phase::PullJournal && e.path.contains("/journal/a/") && e.done > 0
    });
    let mut b = open_with(
        &net,
        "b",
        ReplicaOptions::default()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    // Act
    let stopped = b.sync();
    let journal_reads = net
        .server
        .requests()
        .iter()
        .filter(|r| r.method == Method::Get && r.path.contains("/journal/a/0"))
        .count();
    cancel.reset();
    let finished = b.sync();
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(Error::Cancelled));
    assert_eq!(journal_reads, 1);
    assert!(finished.is_ok());
    assert_eq!(b.list("").len(), 3);
    assert_eq!(journal_keys(&net, "a").len(), 3);
    assert!(journal_keys(&net, "b").is_empty());
}

#[test]
fn writes_the_commit_once_when_token_is_raised_before_it_is_sent() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| e.phase == Phase::PushCommit && e.done == 0);
    let mut a = open_with(
        &net,
        "a",
        ReplicaOptions::default()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    a.put("x", b"hello", PutOptions::default()).unwrap();
    // Act
    let stopped = a.sync();
    let written_when_stopped = journal_keys(&net, "a").len();
    let pending = a.pending();
    cancel.reset();
    let finished = a.sync();
    let again = a.sync();
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(Error::Cancelled));
    assert_eq!(written_when_stopped, 0);
    assert_eq!(pending, 1);
    assert!(finished.is_ok() && again.is_ok());
    assert_eq!(journal_keys(&net, "a").len(), 1);
    let mut b = open(&net, "b");
    b.sync().unwrap();
    assert_eq!(b.get("x").unwrap(), b"hello");
}

#[test]
fn writes_the_commit_once_when_token_is_raised_after_it_is_sent() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| {
        e.phase == Phase::PushCommit && e.done > 0 && e.path.contains("/journal/")
    });
    let mut a = open_with(
        &net,
        "a",
        small_chunks()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    let data = bytes(3_000, 5);
    a.put("x", &data, PutOptions::default()).unwrap();
    // Act
    let stopped = a.sync();
    cancel.reset();
    let finished = a.sync();
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(Error::Cancelled));
    assert!(finished.is_ok());
    assert_eq!(journal_keys(&net, "a").len(), 1);
    assert_eq!(a.pending(), 0);
    let mut b = open(&net, "b");
    b.sync().unwrap();
    assert_eq!(b.get("x").unwrap(), data);
}

#[test]
fn writes_nothing_of_a_chunk_when_it_fails_its_hash() {
    // Arrange
    let net = net();
    let mut a = open_with(&net, "a", small_chunks());
    let rev = a.put("f", &bytes(5_000, 8), PutOptions::default()).unwrap();
    let hash = a.state().get(&rev).unwrap().chunks[2].clone();
    let key = format!(".bucketkeep/blobs/{}/{hash}", &hash[..2]);
    net.server.corrupt("bkt", &key, b"not the chunk".to_vec());
    let mut sink = Sink::new();
    // Act
    let out = a.get_to("f", &mut sink);
    // Assert
    assert!(matches!(out, Err(Error::Integrity(_))), "{out:?}");
    assert_eq!(sink.writes, 2);
}

#[test]
fn uses_the_call_options_when_a_call_carries_its_own() {
    // Arrange
    let net = net();
    let (own, own_progress) = tap(|_| {});
    let mut r = open_with(&net, "a", small_chunks().with_progress(own_progress));
    r.put("big", &bytes(2_000, 4), PutOptions::default())
        .unwrap();
    own.lock().unwrap().clear();
    let (mine, mine_progress) = tap(|_| {});
    let call = CallOptions::default().with_progress(mine_progress);
    let stopper = CancelToken::new();
    stopper.cancel();
    let stopped = CallOptions::default().with_cancel(stopper);
    // Act
    let got = r.get_with("big", &call).unwrap();
    let refused = r.get_with("big", &stopped);
    let plain = r.get("big").unwrap();
    // Assert
    assert_eq!(got, plain);
    assert_eq!(refused, Err(Error::Cancelled));
    assert!(!mine.lock().unwrap().is_empty());
    let own = own.lock().unwrap();
    assert!(!own.is_empty());
    assert!(own.iter().all(|e| e.path == "big" && e.op == "get"));
}

#[test]
fn releases_the_maintenance_lease_when_compact_is_cancelled() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| {
        e.phase == Phase::Compact && e.done == 0 && e.path.contains("/snapshots/")
    });
    let mut a = open_with(
        &net,
        "a",
        ReplicaOptions::default()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    a.put("x", b"1", PutOptions::default()).unwrap();
    a.sync().unwrap();
    // Act
    let stopped = a.compact(&CompactOptions::default());
    let mut b = open(&net, "b");
    let taken = b.acquire_lease("compact", 60_000);
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(Error::Cancelled));
    assert!(taken.is_ok(), "{taken:?}");
}

#[test]
fn honours_the_clients_own_token_when_the_replica_has_none() {
    // Arrange
    let net = net();
    let client_token = CancelToken::new();
    let client = s3(&net, "a").with_cancel(client_token.clone());
    let mut r = Replica::open(client, ReplicaOptions::default(), MemoryStateStore::new()).unwrap();
    r.put("x", b"1", PutOptions::default()).unwrap();
    // Act
    client_token.cancel();
    let stopped = r.sync();
    client_token.reset();
    let resumed = r.sync();
    // Assert
    assert_eq!(stopped.map(|_| ()), Err(Error::Cancelled));
    assert!(resumed.is_ok());
}

#[test]
fn keeps_the_staged_marker_when_a_batch_is_cancelled() {
    // Arrange
    let net = net();
    let cancel = CancelToken::new();
    let (_events, progress) = raise_when(&cancel, |e| {
        e.op == "put" && e.path == "second" && e.phase == Phase::Upload && e.done > 0
    });
    let mut a = open_with(
        &net,
        "a",
        small_chunks()
            .with_cancel(cancel.clone())
            .with_progress(progress),
    );
    // Act
    let out = a.batch(|b| {
        b.put("first", &bytes(2_000, 1), PutOptions::default())?;
        b.put("second", &bytes(2_000, 2), PutOptions::default())
    });
    // Assert
    assert_eq!(out.map(|_| ()), Err(Error::Cancelled));
    assert_eq!(a.pending(), 1);
    assert!(
        net.server
            .keys("bkt")
            .contains(&".bucketkeep/staged/a.json".to_string())
    );
}
