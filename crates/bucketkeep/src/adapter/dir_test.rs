use std::sync::Arc;

use super::testkit::TempDir;
use super::*;
use crate::adapter::S3Adapter;
use crate::http::{HttpRequest, Method, Scheme, Transport, Url};
use crate::s3::{
    Config, Credentials, GetObject, ListObjectsV2, NoSleep, PutObject, S3Client, UploadOptions,
};
use crate::sync::{MemoryStateStore, PutOptions, Replica, ReplicaOptions};
use crate::testing::MemoryS3;
use crate::time::FixedClock;

const T0: u64 = 1_764_400_000_000;

type Adapter = S3Adapter<DirBackend>;

fn adapter(dir: &TempDir) -> Adapter {
    let clock = Arc::new(FixedClock::new(T0));
    let server = S3Adapter::with_backend(DirBackend::new(dir.path()).unwrap(), clock);
    server.create_bucket("bkt");
    server
}

fn client(server: &Adapter, id: &str) -> S3Client<Adapter> {
    let config = Config::new(
        id,
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    S3Client::new(config, server.clone()).with_sleeper(Box::new(NoSleep))
}

fn raw(server: &mut Adapter, method: Method, path: &str, body: &[u8]) -> crate::http::HttpResponse {
    let url = Url {
        scheme: Scheme::Http,
        host: "s3.test".into(),
        port: None,
        path: path.into(),
        query: Vec::new(),
    };
    server
        .send(&HttpRequest::new(method, url).with_body(body.to_vec()))
        .unwrap()
}

/// The keys and common prefixes of every page of a listing, in the order the server gave them.
fn every_entry<T: Transport>(
    c: &mut S3Client<T>,
    request: &dyn Fn(Option<String>) -> ListObjectsV2,
) -> Vec<String> {
    let mut seen = Vec::new();
    let mut token = None;
    loop {
        let page = c.list_objects_v2(&request(token.clone())).unwrap();
        seen.extend(page.objects.iter().map(|o| o.key.clone()));
        seen.extend(page.common_prefixes.iter().cloned());
        token = page.next_continuation_token;
        if token.is_none() {
            return seen;
        }
    }
}

fn files_under(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for item in fs::read_dir(&d).unwrap() {
            let item = item.unwrap();
            if item.file_type().unwrap().is_dir() {
                stack.push(item.path());
            } else {
                let rel = item.path().strip_prefix(dir).unwrap().to_path_buf();
                out.push(rel.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn stores_object_at_bucket_and_key_path_when_put() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    // Act
    c.put_object(PutObject::new("journal/a/0001.json", b"{}".to_vec()))
        .unwrap();
    // Assert
    let on_disk = fs::read(
        dir.path()
            .join("bkt")
            .join("journal")
            .join("a")
            .join("0001.json"),
    );
    assert_eq!(on_disk.unwrap(), b"{}");
    assert_eq!(
        files_under(&dir.path().join("bkt")),
        ["journal/a/0001.json"]
    );
}

#[test]
fn round_trips_keys_when_they_hold_spaces_plus_unicode_and_dollar() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    let keys = [
        "a b/c d.txt",
        "plus+sign",
        "naïve/日本語.txt",
        "cost$/$1",
        "pct%20/x",
    ];
    // Act
    for (i, k) in keys.iter().enumerate() {
        c.put_object(PutObject::new(*k, vec![i as u8])).unwrap();
    }
    let got: Vec<Vec<u8>> = keys
        .iter()
        .map(|k| c.get_object(GetObject::new(*k)).unwrap().body)
        .collect();
    let listed: Vec<String> = c
        .list_all("", None)
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    // Assert
    assert_eq!(got, (0..5u8).map(|i| vec![i]).collect::<Vec<_>>());
    let mut want: Vec<String> = keys.iter().map(|k| (*k).to_string()).collect();
    want.sort();
    assert_eq!(listed, want);
}

const AWKWARD_KEYS: [&str; 12] = [
    "d<e>",
    "dir:x/a|b?c*",
    "say \"hi\"/x",
    "CON/NUL.txt",
    "com1",
    "trailing.",
    "trailing /x ",
    "%3C",
    "%25/%63on",
    "a%20",
    "a;b",
    "tab\there",
];

#[test]
fn stores_escaped_names_when_keys_hold_what_windows_forbids() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    // Act
    for (i, k) in AWKWARD_KEYS.iter().enumerate() {
        c.put_object(PutObject::new(*k, vec![i as u8])).unwrap();
    }
    // Assert
    let mut on_disk = files_under(&dir.path().join("bkt"));
    on_disk.sort();
    let mut want = [
        "d%3Ce%3E",
        "dir%3Ax/a%7Cb%3Fc%2A",
        "say %22hi%22/x",
        "%43ON/%4EUL.txt",
        "%63om1",
        "trailing%2E",
        "trailing%20/x%20",
        "%253C",
        "%2525/%2563on",
        "a%2520",
        "a;b",
        "tab%09here",
    ]
    .map(String::from);
    want.sort();
    assert_eq!(on_disk, want);
    for (i, k) in AWKWARD_KEYS.iter().enumerate() {
        assert_eq!(c.get_object(GetObject::new(*k)).unwrap().body, [i as u8]);
    }
}

#[test]
fn lists_like_the_memory_server_when_keys_need_escaping() {
    // Arrange
    let dir = TempDir::new();
    let folder = adapter(&dir);
    let memory = MemoryS3::new(Arc::new(FixedClock::new(T0)));
    memory.add_credentials("ak", "sk");
    memory.create_bucket("bkt");
    let mut keys: Vec<&str> = AWKWARD_KEYS.to_vec();
    keys.extend([
        "a<", "a=", "a%3x", "a%", "a", "a;", "w<e>/f", "con/x", "CON.txt",
    ]);
    let mut cf = client(&folder, "f");
    let config = Config::new(
        "m",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let mut cm = S3Client::new(config, memory).with_sleeper(Box::new(NoSleep));
    for k in &keys {
        cf.put_object(PutObject::new(*k, b"x".to_vec())).unwrap();
        cm.put_object(PutObject::new(*k, b"x".to_vec())).unwrap();
    }
    let queries = [
        ("", None, 1000),
        ("", None, 1),
        ("", Some("/"), 2),
        ("a", None, 3),
        ("a<", None, 1000),
        ("w<", Some("/"), 1000),
        ("w<e>/", None, 1000),
        ("CON", None, 1),
        ("%", None, 1000),
        ("trailing ", Some("/"), 1000),
    ];
    // Act / Assert
    for (prefix, delimiter, max) in queries {
        let request = |token: Option<String>| ListObjectsV2 {
            prefix: prefix.into(),
            delimiter: delimiter.map(str::to_string),
            max_keys: Some(max),
            continuation_token: token,
            ..ListObjectsV2::default()
        };
        let on_folder = every_entry(&mut cf, &request);
        let on_memory = every_entry(&mut cm, &request);
        assert_eq!(
            on_folder, on_memory,
            "prefix {prefix:?} delimiter {delimiter:?} max {max}"
        );
    }
}

#[test]
fn ignores_files_when_their_name_is_not_one_the_adapter_writes() {
    // Arrange: `%25` is how the key `%` would be spelled only as `%`, so a file with this name
    // is foreign and must not shadow a key.
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    fs::write(dir.path().join("bkt").join("%25"), b"stray").unwrap();
    c.put_object(PutObject::new("%", b"real".to_vec())).unwrap();
    // Act
    let listed: Vec<String> = c
        .list_all("", None)
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    // Assert
    assert_eq!(listed, ["%"]);
    assert_eq!(c.get_object(GetObject::new("%")).unwrap().body, b"real");
}

#[test]
fn refuses_key_with_s3_error_when_it_would_leave_the_bucket_folder() {
    // Arrange
    let dir = TempDir::new();
    let mut server = adapter(&dir);
    let keys = [
        "../escape",
        "a/../../escape",
        "a/./b",
        "a//b",
        "/abs",
        "a\\b",
        "a/",
        "x/.bk-tmp-1",
        "nul\0byte",
    ];
    // Act
    let statuses: Vec<u16> = keys
        .iter()
        .map(|k| raw(&mut server, Method::Put, &format!("/bkt/{k}"), b"x").status)
        .collect();
    let body = raw(&mut server, Method::Put, "/bkt/../escape", b"x").body;
    // Assert
    assert_eq!(statuses, vec![400; keys.len()]);
    assert!(String::from_utf8_lossy(&body).contains("InvalidArgument"));
    assert!(!dir.path().join("escape").exists());
    assert!(!dir.path().parent().unwrap().join("escape").exists());
    assert!(files_under(dir.path()).iter().all(|f| f == ".bk-lock"));
}

#[test]
fn refuses_reads_with_s3_error_when_key_traverses() {
    // Arrange
    let dir = TempDir::new();
    let mut server = adapter(&dir);
    fs::write(dir.path().join("secret.txt"), b"s").unwrap();
    // Act
    let get = raw(&mut server, Method::Get, "/bkt/../secret.txt", b"");
    let del = raw(&mut server, Method::Delete, "/bkt/../secret.txt", b"");
    // Assert
    assert_eq!(get.status, 400);
    assert_eq!(del.status, 400);
    assert!(dir.path().join("secret.txt").exists());
}

#[test]
fn hides_partial_object_when_a_write_crashed_before_the_rename() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    c.put_object(PutObject::new("docs/old.txt", b"old".to_vec()))
        .unwrap();
    let folder = dir.path().join("bkt").join("docs");
    fs::write(folder.join(".bk-tmp-deadbeef"), b"half a wri").unwrap();
    fs::write(dir.path().join("bkt").join(".bk-tmp-cafe"), b"half").unwrap();
    // Act
    let listed = c.list_all("", None).unwrap();
    let missing = c.get_object(GetObject::new(".bk-tmp-cafe"));
    c.put_object(PutObject::new("docs/new.txt", b"new".to_vec()))
        .unwrap();
    let after = c.list_all("", None).unwrap();
    // Assert
    let keys = |l: &[crate::s3::ObjectSummary]| l.iter().map(|o| o.key.clone()).collect::<Vec<_>>();
    assert_eq!(keys(&listed), ["docs/old.txt"]);
    assert!(missing.is_err());
    assert_eq!(keys(&after), ["docs/new.txt", "docs/old.txt"]);
    assert_eq!(
        c.get_object(GetObject::new("docs/old.txt")).unwrap().body,
        b"old"
    );
}

#[test]
fn leaves_old_object_and_no_stray_file_when_if_none_match_loses() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    c.put_object(PutObject::new("k", b"old".to_vec())).unwrap();
    let mut put = PutObject::new("k", b"new".to_vec());
    put.if_none_match = Some("*".into());
    // Act
    let lost = c.put_object(put);
    // Assert
    assert!(matches!(lost, Err(crate::Error::Precondition)));
    assert_eq!(files_under(&dir.path().join("bkt")), ["k"]);
    assert_eq!(c.get_object(GetObject::new("k")).unwrap().body, b"old");
}

#[test]
fn lets_exactly_one_writer_win_when_adapters_race_on_if_none_match() {
    // Arrange
    let dir = TempDir::new();
    let first = adapter(&dir);
    let wins = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let mut server = S3Adapter::with_backend(
                    DirBackend::new(dir.path()).unwrap(),
                    Arc::new(FixedClock::new(T0)),
                );
                scope.spawn(move || {
                    let url = Url::parse("http://s3.test/bkt/imports/once.json").unwrap();
                    let req = HttpRequest::new(Method::Put, url)
                        .with_header("if-none-match", "*")
                        .with_body(format!("writer {i}").into_bytes());
                    server.send(&req).unwrap().status
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect::<Vec<_>>()
    });
    // Assert
    assert_eq!(wins.iter().filter(|s| **s == 200).count(), 1, "{wins:?}");
    assert_eq!(wins.iter().filter(|s| **s == 412).count(), 7, "{wins:?}");
    let body = first.object("bkt", "imports/once.json").unwrap();
    assert!(String::from_utf8(body).unwrap().starts_with("writer "));
}

#[test]
fn replaces_only_the_version_read_when_put_is_if_match_across_adapters() {
    // Arrange
    let dir = TempDir::new();
    let a = adapter(&dir);
    let b = adapter(&dir);
    let mut ca = client(&a, "a");
    let mut cb = client(&b, "b");
    let v1 = ca
        .put_object(PutObject::new("lease", b"1".to_vec()))
        .unwrap();
    let mut by_b = PutObject::new("lease", b"2".to_vec());
    by_b.if_match = Some(v1.etag.clone());
    let mut stale = PutObject::new("lease", b"3".to_vec());
    stale.if_match = Some(v1.etag);
    // Act
    let won = cb.put_object(by_b);
    let lost = ca.put_object(stale);
    // Assert
    assert!(won.is_ok());
    assert!(matches!(lost, Err(crate::Error::Precondition)));
    assert_eq!(ca.get_object(GetObject::new("lease")).unwrap().body, b"2");
}

#[test]
fn converges_two_replicas_when_adapters_share_one_folder() {
    // Arrange
    let dir = TempDir::new();
    let a_server = adapter(&dir);
    let b_server = adapter(&dir);
    let open = |server: &Adapter, id: &str| {
        Replica::open(
            client(server, id),
            ReplicaOptions::default(),
            MemoryStateStore::new(),
        )
        .unwrap()
    };
    let mut a = open(&a_server, "a");
    let mut b = open(&b_server, "b");
    // Act
    std::thread::scope(|scope| {
        let ha = scope.spawn(|| {
            for i in 0..15 {
                a.put(
                    &format!("docs/a{i}.txt"),
                    format!("a{i}").as_bytes(),
                    PutOptions::default(),
                )
                .unwrap();
                a.sync().unwrap();
            }
        });
        let hb = scope.spawn(|| {
            for i in 0..15 {
                b.put(
                    &format!("docs/b{i}.txt"),
                    format!("b{i}").as_bytes(),
                    PutOptions::default(),
                )
                .unwrap();
                b.sync().unwrap();
            }
        });
        ha.join().unwrap();
        hb.join().unwrap();
    });
    a.sync().unwrap();
    b.sync().unwrap();
    a.sync().unwrap();
    // Assert
    let names = |r: &Replica<Adapter, MemoryStateStore>| {
        r.list("docs")
            .into_iter()
            .map(|e| e.path.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&a).len(), 30);
    assert_eq!(names(&a), names(&b));
    assert_eq!(b.get("docs/a14.txt").unwrap(), b"a14");
    assert_eq!(a.get("docs/b14.txt").unwrap(), b"b14");
}

#[test]
fn lists_like_the_memory_server_when_keys_mix_dots_slashes_and_prefixes() {
    // Arrange
    let dir = TempDir::new();
    let folder = adapter(&dir);
    let memory = MemoryS3::new(Arc::new(FixedClock::new(T0)));
    memory.add_credentials("ak", "sk");
    memory.create_bucket("bkt");
    let keys = [
        "a.txt", "a/b", "a/b.d", "a/c/d", "a0", "a-b/x", "ünï/x", "z z/1", "z z/2", "z+z/1", "zz",
    ];
    let mut cf = client(&folder, "f");
    let config = Config::new(
        "m",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let mut cm = S3Client::new(config, memory).with_sleeper(Box::new(NoSleep));
    for k in &keys {
        cf.put_object(PutObject::new(*k, b"x".to_vec())).unwrap();
        cm.put_object(PutObject::new(*k, b"x".to_vec())).unwrap();
    }
    let queries = [
        ("", None, 1000),
        ("", Some("/"), 1000),
        ("a", None, 1000),
        ("a/", Some("/"), 1000),
        ("a", Some("/"), 2),
        ("", None, 3),
        ("z", None, 1000),
        ("z ", Some("/"), 1000),
    ];
    // Act / Assert
    for (prefix, delimiter, max) in queries {
        let request = |token: Option<String>| ListObjectsV2 {
            prefix: prefix.into(),
            delimiter: delimiter.map(str::to_string),
            max_keys: Some(max),
            continuation_token: token,
            ..ListObjectsV2::default()
        };
        let on_folder = every_entry(&mut cf, &request);
        let on_memory = every_entry(&mut cm, &request);
        assert_eq!(
            on_folder, on_memory,
            "prefix {prefix:?} delimiter {delimiter:?} max {max}"
        );
    }
}

#[test]
fn stages_parts_outside_the_bucket_when_multipart_upload_is_open() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    server.set_min_part_size(1);
    let mut c = client(&server, "a");
    let opts = UploadOptions::default();
    // Act
    let id = c.create_multipart_upload("big/obj", &opts).unwrap();
    c.upload_part("big/obj", &id, 1, b"hello ".to_vec())
        .unwrap();
    let open_listing = c.list_all("", None).unwrap();
    let staged = files_under(&dir.path().join(UPLOADS_DIR));
    c.abort_multipart_upload("big/obj", &id).unwrap();
    // Assert
    assert!(open_listing.is_empty());
    assert_eq!(staged.len(), 2, "{staged:?}");
    assert!(files_under(&dir.path().join(UPLOADS_DIR)).is_empty());
    assert!(files_under(&dir.path().join("bkt")).is_empty());
}

#[test]
fn removes_empty_folders_when_the_last_object_in_them_is_deleted() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    c.put_object(PutObject::new("a/b/c.txt", b"x".to_vec()))
        .unwrap();
    c.put_object(PutObject::new("a/keep.txt", b"x".to_vec()))
        .unwrap();
    // Act
    c.delete_object("a/b/c.txt", None).unwrap();
    // Assert
    assert!(!dir.path().join("bkt").join("a").join("b").exists());
    assert!(dir.path().join("bkt").join("a").join("keep.txt").exists());
    assert!(c.head_object("a/b/c.txt").unwrap().is_none());
}

#[test]
fn refuses_key_when_it_is_also_a_folder_of_other_keys() {
    // Arrange
    let dir = TempDir::new();
    let mut server = adapter(&dir);
    raw(&mut server, Method::Put, "/bkt/a/b", b"x");
    // Act
    let over_folder = raw(&mut server, Method::Put, "/bkt/a", b"y");
    raw(&mut server, Method::Put, "/bkt/c", b"x");
    let under_object = raw(&mut server, Method::Put, "/bkt/c/d", b"y");
    // Assert
    assert_eq!(over_folder.status, 409);
    assert_eq!(under_object.status, 409);
    assert_eq!(server.keys("bkt"), ["a/b", "c"]);
}

#[test]
fn stamps_objects_with_the_adapter_clock_when_listing() {
    // Arrange
    let dir = TempDir::new();
    let clock = Arc::new(FixedClock::new(T0));
    let server = S3Adapter::with_backend(DirBackend::new(dir.path()).unwrap(), clock.clone());
    server.create_bucket("bkt");
    let mut c = client(&server, "a");
    c.put_object(PutObject::new("old", b"x".to_vec())).unwrap();
    clock.advance(86_400_000);
    c.put_object(PutObject::new("new", b"x".to_vec())).unwrap();
    // Act
    let listed = c.list_all("", None).unwrap();
    // Assert
    let ms = |k: &str| {
        listed
            .iter()
            .find(|o| o.key == k)
            .and_then(|o| o.last_modified)
            .map(|t| t.as_ms())
    };
    assert_eq!(ms("old"), Some(T0));
    assert_eq!(ms("new"), Some(T0 + 86_400_000));
}

#[test]
fn refuses_bucket_delete_when_it_holds_objects() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut c = client(&server, "a");
    c.create_bucket("other").unwrap();
    c.put_object(PutObject::new("k", b"x".to_vec())).unwrap();
    // Act
    let full = c.delete_bucket("bkt");
    let empty = c.delete_bucket("other");
    // Assert
    assert!(full.is_err());
    assert!(empty.is_ok());
    assert!(dir.path().join("bkt").join("k").exists());
    assert!(!dir.path().join("other").exists());
}

#[test]
fn opens_the_same_replica_when_the_folder_is_copied_to_another_server() {
    // Arrange
    let dir = TempDir::new();
    let server = adapter(&dir);
    let mut a = Replica::open(
        client(&server, "a"),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    )
    .unwrap();
    a.put("docs/one.txt", b"one", PutOptions::default())
        .unwrap();
    a.put("docs/big.bin", &vec![7u8; 300_000], PutOptions::default())
        .unwrap();
    a.sync().unwrap();
    let memory = MemoryS3::new(Arc::new(FixedClock::new(T0)));
    memory.add_credentials("ak", "sk");
    memory.create_bucket("bkt");
    let config = Config::new(
        "copier",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let mut copier = S3Client::new(config.clone(), memory.clone());
    let mut source = client(&server, "reader");
    // Act
    for o in source.list_all("", None).unwrap() {
        let body = source
            .get_object(GetObject::new(o.key.as_str()))
            .unwrap()
            .body;
        copier
            .put_object(PutObject::new(o.key.as_str(), body))
            .unwrap();
    }
    let config_b = Config::new(
        "b",
        "http://127.0.0.1:9000",
        "bkt",
        Credentials::new("ak", "sk"),
    )
    .unwrap();
    let mut b = Replica::open(
        S3Client::new(config_b, memory),
        ReplicaOptions::default(),
        MemoryStateStore::new(),
    )
    .unwrap();
    b.sync().unwrap();
    b.put("docs/two.txt", b"two", PutOptions::default())
        .unwrap();
    b.sync().unwrap();
    // Assert
    assert_eq!(b.get("docs/one.txt").unwrap(), b"one");
    assert_eq!(b.get("docs/big.bin").unwrap().len(), 300_000);
    assert_eq!(b.get("docs/two.txt").unwrap(), b"two");
    assert!(b.state().conflicts().is_empty());
}
