//! Progress and cancellation across the S3 client.

use std::sync::{Arc, Mutex};

use super::*;
use crate::http::{HttpRequest, HttpResponse, Method, Transport};
use crate::s3::test_support::{T0, client};
use crate::testing::{Fault, MemoryS3};
use crate::time::{Clock, FixedClock, SystemClock};
use crate::{CallOptions, CancelToken, Error, Phase, ProgressEvent, Result, TransportKind};

type Events = Arc<Mutex<Vec<ProgressEvent>>>;

fn recorder() -> (Events, Arc<dyn crate::Progress>) {
    let events: Events = Arc::default();
    let sink = Arc::clone(&events);
    let progress = Arc::new(move |e: &ProgressEvent| {
        if let Ok(mut v) = sink.lock() {
            v.push(e.clone());
        }
    });
    (events, progress)
}

fn shape(events: &Events) -> Vec<(Phase, u64, Option<u64>)> {
    events
        .lock()
        .unwrap()
        .iter()
        .map(|e| (e.phase, e.done, e.total))
        .collect()
}

type Run = Box<dyn Fn(&mut S3Client<MemoryS3>) -> Result<()>>;

fn method<R: 'static>(
    name: &'static str,
    f: impl Fn(&mut S3Client<MemoryS3>) -> Result<R> + 'static,
) -> (&'static str, Run) {
    (name, Box::new(move |c| f(c).map(|_| ())))
}

/// Every method of `S3Client` that talks to the bucket, with arguments that need no setup.
fn every_method() -> Vec<(&'static str, Run)> {
    let tags = vec![("k".to_string(), "v".to_string())];
    vec![
        method("list_buckets", |c| c.list_buckets()),
        method("create_bucket", |c| c.create_bucket("other")),
        method("head_bucket", |c| c.head_bucket("bkt")),
        method("delete_bucket", |c| c.delete_bucket("other")),
        method("get_bucket_location", |c| c.get_bucket_location()),
        method("get_bucket_versioning", |c| c.get_bucket_versioning()),
        method("put_bucket_versioning", |c| {
            c.put_bucket_versioning(VersioningStatus::Enabled)
        }),
        method("get_bucket_policy", |c| c.get_bucket_policy()),
        method("put_bucket_policy", |c| c.put_bucket_policy("{}")),
        method("delete_bucket_policy", |c| c.delete_bucket_policy()),
        method("get_bucket_cors", |c| c.get_bucket_cors()),
        method("put_bucket_cors", |c| c.put_bucket_cors("<x/>")),
        method("delete_bucket_cors", |c| c.delete_bucket_cors()),
        method("get_bucket_lifecycle", |c| c.get_bucket_lifecycle()),
        method("put_bucket_lifecycle", |c| c.put_bucket_lifecycle("<x/>")),
        method("delete_bucket_lifecycle", |c| c.delete_bucket_lifecycle()),
        method("get_bucket_encryption", |c| c.get_bucket_encryption()),
        method("put_bucket_encryption", |c| c.put_bucket_encryption("<x/>")),
        method("delete_bucket_encryption", |c| c.delete_bucket_encryption()),
        method("get_bucket_tagging", |c| c.get_bucket_tagging()),
        method("put_bucket_tagging", {
            let t = tags.clone();
            move |c| c.put_bucket_tagging(&t)
        }),
        method("delete_bucket_tagging", |c| c.delete_bucket_tagging()),
        method("get_bucket_acl", |c| c.get_bucket_acl()),
        method("put_object", |c| {
            c.put_object(PutObject::new("k", b"v".to_vec()))
        }),
        method("get_object", |c| c.get_object(GetObject::new("k"))),
        method("head_object", |c| c.head_object("k")),
        method("delete_object", |c| c.delete_object("k", None)),
        method("delete_objects", |c| c.delete_objects(&["k"])),
        method("delete_object_versions", |c| {
            c.delete_object_versions(&[("k", None)])
        }),
        method("copy_object", |c| c.copy_object(CopyObject::new("a", "b"))),
        method("put_object_tagging", {
            let t = tags.clone();
            move |c| c.put_object_tagging("k", &t)
        }),
        method("get_object_tagging", |c| c.get_object_tagging("k")),
        method("delete_object_tagging", |c| c.delete_object_tagging("k")),
        method("get_object_attributes", |c| c.get_object_attributes("k")),
        method("put_object_acl", |c| c.put_object_acl("k", "private")),
        method("get_object_acl", |c| c.get_object_acl("k")),
        method("create_multipart_upload", |c| {
            c.create_multipart_upload("m", &UploadOptions::default())
        }),
        method("upload_part", |c| {
            c.upload_part("m", "id", 1, b"x".to_vec())
        }),
        method("upload_part_copy", |c| {
            c.upload_part_copy("m", "id", 1, "k", None)
        }),
        method("list_parts", |c| c.list_parts("m", "id")),
        method("complete_multipart_upload", |c| {
            let part = CompletedPart {
                part_number: 1,
                etag: "e".into(),
            };
            c.complete_multipart_upload("m", "id", &[part])
        }),
        method("abort_multipart_upload", |c| {
            c.abort_multipart_upload("m", "id")
        }),
        method("list_multipart_uploads", |c| c.list_multipart_uploads("")),
        method("upload", |c| {
            c.upload("big", &[7; 100], &UploadOptions::default())
        }),
        method("list_objects_v2", |c| {
            c.list_objects_v2(&ListObjectsV2::default())
        }),
        method("list_all", |c| c.list_all("", None)),
        method("list_objects_v1", |c| c.list_objects_v1("", None, 10)),
        method("list_object_versions", |c| {
            c.list_object_versions("", None, None, 10)
        }),
        method("list_all_versions", |c| c.list_all_versions("")),
        method("raw", |c| {
            c.raw(RawRequest {
                method: Method::Get,
                key: None,
                query: Vec::new(),
                headers: Vec::new(),
                body: Vec::new(),
            })
        }),
    ]
}

#[test]
fn reports_progress_when_any_method_runs_with_a_receiver() {
    // Arrange / Act
    let mut silent = Vec::new();
    for (name, run) in every_method() {
        let (mut c, _, _) = client();
        let (events, progress) = recorder();
        c.set_call_options(CallOptions::default().with_progress(progress));
        let _ = run(&mut c);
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
        let (mut c, server, _) = client();
        let cancel = CancelToken::new();
        cancel.cancel();
        c.set_call_options(CallOptions::default().with_cancel(cancel));
        let out = run(&mut c);
        if out != Err(Error::Cancelled) || !server.requests().is_empty() {
            wrong.push(name);
        }
    }
    // Assert
    assert_eq!(wrong, Vec::<&str>::new());
}

#[test]
fn reports_zero_to_total_when_a_small_object_is_put() {
    // Arrange
    let (mut c, _, _) = client();
    let (events, progress) = recorder();
    c.set_call_options(CallOptions::default().with_progress(progress));
    // Act
    c.put_object(PutObject::new("dir/a", vec![1; 3072]))
        .unwrap();
    // Assert
    assert_eq!(
        shape(&events),
        [
            (Phase::Upload, 0, Some(3072)),
            (Phase::Upload, 3072, Some(3072))
        ]
    );
}

#[test]
fn reports_bytes_received_when_an_object_is_got() {
    // Arrange
    let (mut c, _, _) = client();
    c.put_object(PutObject::new("a", vec![1; 500])).unwrap();
    let (events, progress) = recorder();
    c.set_call_options(CallOptions::default().with_progress(progress));
    // Act
    c.get_object(GetObject::new("a")).unwrap();
    // Assert
    assert_eq!(
        shape(&events),
        [
            (Phase::Download, 0, None),
            (Phase::Download, 500, Some(500))
        ]
    );
}

#[test]
fn restores_the_clients_options_when_a_call_scope_ends() {
    // Arrange
    let (mut c, _, _) = client();
    let (own, own_progress) = recorder();
    let (scoped, scoped_progress) = recorder();
    c.set_call_options(CallOptions::default().with_progress(own_progress));
    let call = CallOptions::default().with_progress(scoped_progress);
    // Act
    c.with_call(&call, |c| c.put_object(PutObject::new("a", b"1".to_vec())))
        .unwrap();
    c.put_object(PutObject::new("b", b"2".to_vec())).unwrap();
    // Assert
    let keys =
        |e: &Events| -> Vec<String> { e.lock().unwrap().iter().map(|e| e.path.clone()).collect() };
    assert_eq!(keys(&scoped), ["a", "a"]);
    assert_eq!(keys(&own), ["b", "b"]);
}

/// Raises the token and fails as a transport that stops mid-flight would.
struct CancelsMidFlight(CancelToken);

impl Transport for CancelsMidFlight {
    fn send(&mut self, _req: &HttpRequest) -> Result<HttpResponse> {
        self.0.cancel();
        Err(Error::transport(
            TransportKind::Cancelled,
            "stopped while bytes moved",
        ))
    }
}

fn config() -> Config {
    Config::new(
        "c1",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap()
}

#[test]
fn returns_cancelled_when_transport_reports_cancellation() {
    // Arrange
    let cancel = CancelToken::new();
    let mut c = S3Client::with_clock(
        config(),
        CancelsMidFlight(cancel.clone()),
        Arc::new(FixedClock::new(T0)),
    )
    .with_cancel(cancel);
    // Act
    let out = c.put_object(PutObject::new("k", b"v".to_vec()));
    // Assert
    assert_eq!(out.map(|_| ()), Err(Error::Cancelled));
}

/// Raises the token during its first wait and counts any time it is then still asked to wait.
struct RaisesWhileSleeping {
    cancel: CancelToken,
    waited_after_raise_ms: Arc<Mutex<u64>>,
}

impl Sleeper for RaisesWhileSleeping {
    fn sleep_ms(&mut self, ms: u64) {
        if self.cancel.is_cancelled() {
            if let Ok(mut left) = self.waited_after_raise_ms.lock() {
                *left += ms;
            }
        } else {
            self.cancel.cancel();
        }
    }
}

#[test]
fn stops_waiting_when_token_is_raised_during_backoff() {
    // Arrange
    let (c, server, _) = client();
    server.fail_next(|r| r.method == Method::Put, Fault::Status(503, "SlowDown"));
    let cancel = CancelToken::new();
    let waited = Arc::new(Mutex::new(0));
    let mut c = c
        .with_sleeper(Box::new(RaisesWhileSleeping {
            cancel: cancel.clone(),
            waited_after_raise_ms: Arc::clone(&waited),
        }))
        .with_cancel(cancel);
    // Act
    let out = c.put_object(PutObject::new("k", b"v".to_vec()));
    // Assert
    assert_eq!(out.map(|_| ()), Err(Error::Cancelled));
    assert_eq!(*waited.lock().unwrap(), 0);
    assert_eq!(server.requests().len(), 1);
}

#[test]
fn returns_within_a_slice_when_a_real_backoff_is_cancelled() {
    // Arrange: a first failure, then a back-off of seconds that the token cuts short.
    let clock = Arc::new(FixedClock::new(T0));
    let server = MemoryS3::new(clock.clone());
    server.add_credentials("ak", "sk");
    server.create_bucket("bkt");
    server.fail_next(|r| r.method == Method::Put, Fault::Status(503, "SlowDown"));
    let slow = RetryPolicy {
        max_attempts: 3,
        base_delay_ms: 10_000,
        max_delay_ms: 10_000,
    };
    let cancel = CancelToken::new();
    let mut c = S3Client::with_clock(config().with_retry(slow), server, clock)
        .with_sleeper(Box::new(ThreadSleeper))
        .with_cancel(cancel.clone());
    let raiser = std::thread::spawn(move || {
        ThreadSleeper.sleep_ms(100);
        cancel.cancel();
    });
    let started = SystemClock.now_ms();
    // Act
    let out = c.put_object(PutObject::new("k", b"v".to_vec()));
    let elapsed = SystemClock.now_ms() - started;
    // Assert: 100 ms until raised, then one slice, plus slack for a loaded machine.
    raiser.join().unwrap();
    assert_eq!(out.map(|_| ()), Err(Error::Cancelled));
    assert!(
        elapsed < 100 + 2 * CANCEL_SLICE_MS + 150,
        "took {elapsed} ms"
    );
}

#[test]
fn aborts_the_multipart_upload_when_a_cancelled_upload_cleans_up() {
    // Arrange
    let (mut c, server, _) = client();
    server.set_min_part_size(1);
    let cancel = CancelToken::new();
    let raiser = cancel.clone();
    let sent = Arc::new(Mutex::new(0));
    let counter = Arc::clone(&sent);
    let progress = Arc::new(move |e: &ProgressEvent| {
        let part = e.op == "UploadPart" && e.done > 0;
        if part
            && counter
                .lock()
                .map(|mut n| {
                    *n += 1;
                    *n == 2
                })
                .unwrap_or(false)
        {
            raiser.cancel();
        }
    });
    c.set_call_options(CallOptions::new(progress, cancel));
    let opts = UploadOptions {
        part_size: 10,
        ..UploadOptions::default()
    };
    // Act
    let out = c.upload("big", &[1; 55], &opts);
    c.set_call_options(CallOptions::default());
    let left = c.list_multipart_uploads("").unwrap();
    // Assert
    assert_eq!(out.map(|_| ()), Err(Error::Cancelled));
    assert!(left.is_empty(), "{left:?}");
}
