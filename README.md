# bucketkeep

Turn any S3-compatible bucket into revisioned, conflict-aware backup and sync storage. Your app
(or its backend) links bucketkeep and stops hand-writing the sync logic: revisions, history and
restore, conflict detection and resolution, deletes and moves, chunked deduplicated content,
snapshots, garbage collection, encryption and an optional audit log of every operation, all
kept inside the bucket.

- **Zero dependencies.** `std`, `core` and `alloc` only; SHA-256, HMAC, HKDF, PBKDF2, MD5,
  ChaCha20-Poly1305, SigV4, XML, JSON and HTTP/1.1 are implemented in-tree and tested against
  published vectors.
- **A Rust library and a WebAssembly module.** The `.wasm` speaks JSON over linear memory, so
  Go, Python, Kotlin, Swift, JavaScript or anything else with a WASM runtime can use it.
- **The whole S3 API.** Typed calls for objects, buckets, listings, versions, multipart uploads,
  tagging, ACLs, policies, CORS, lifecycle, encryption config and presigned URLs, plus a signed
  raw-request escape hatch for everything else.
- **Made for sync clients.** Files, directories, symlinks, POSIX modes and mtimes, three-way
  reconciliation of a local tree, case-collision detection and conflict copies, so an
  iCloud/Drive-style desktop client can be built on top.

> Status: pre-1.0. Releases are cut nightly from `main` when there is something to release.

## Install

```toml
[dependencies]
bucketkeep = { git = "https://github.com/fmsouza/bucketkeep", tag = "v0.1.0" }
```

Every [release](https://github.com/fmsouza/bucketkeep/releases) carries the crate
(`bucketkeep-X.Y.Z.crate`), the WebAssembly module (`bucketkeep-X.Y.Z.wasm`), the changelog,
`SHA256SUMS` and signed build provenance:

```bash
gh attestation verify bucketkeep-0.1.0.wasm -R fmsouza/bucketkeep
```

## Quick start

```rust
use bucketkeep::http::{StdTransport, StdTransportOptions};
use bucketkeep::s3::{Config, Credentials, S3Client};
use bucketkeep::sync::{FileStateStore, PutOptions, Replica, ReplicaOptions};

let config = Config::new(
    "laptop-1",                      // client id: one per device or process
    "http://127.0.0.1:9000",         // any S3-compatible endpoint
    "my-bucket",
    Credentials::new(access_key, secret_key),
)?;
let s3 = S3Client::new(config, StdTransport::new(StdTransportOptions::default()));
let mut replica = Replica::open(s3, ReplicaOptions::default(), FileStateStore::new("state.json"))?;

replica.put("notes/a.md", b"hello", PutOptions::default())?;
replica.sync()?;                                   // pull, settle conflicts, push

let bytes = replica.get("notes/a.md")?;
let history = replica.history("notes/a.md")?;     // newest first
replica.restore("notes/a.md", &history[1].rev)?;  // a new revision with old content
```

Two replicas with different client ids, on any machines, converge after each `sync()`.

### HTTPS

A std-only crate cannot do TLS safely, so `StdTransport` speaks plain HTTP. Whatever the
transport, the client refuses plain `http://` to non-loopback hosts unless
`Config::with_insecure_http()` (WASM: `"insecure_http": true`) allows it. For HTTPS, hand bucketkeep the HTTP
client your app already trusts by implementing `Transport`. Send every header as given, since
they are signed:

```rust
use bucketkeep::http::{Headers, HttpRequest, HttpResponse, Transport};

struct Https(reqwest::blocking::Client);

impl Transport for Https {
    fn send(&mut self, req: &HttpRequest) -> bucketkeep::Result<HttpResponse> {
        let err = |e: reqwest::Error| bucketkeep::Error::Transport(e.to_string());
        let method = reqwest::Method::from_bytes(req.method.as_str().as_bytes())
            .map_err(|e| bucketkeep::Error::Transport(e.to_string()))?;
        let mut call = self.0.request(method, req.url.to_string()).body(req.body.clone());
        for (name, value) in req.headers.iter() {
            call = call.header(name, value);
        }
        let resp = call.send().map_err(err)?;
        let status = resp.status().as_u16();
        let mut headers = Headers::new();
        for (name, value) in resp.headers() {
            if let Ok(v) = value.to_str() {
                headers.append(name.as_str(), v);
            }
        }
        let body = resp.bytes().map_err(err)?.to_vec();
        Ok(HttpResponse { status, headers, body })
    }
}
```

### Raw S3

`S3Client` alone is a complete S3 client:

```rust
use bucketkeep::s3::{GetObject, PutObject, UploadOptions};

s3.put_object(PutObject::new("photos/a.jpg", jpeg))?;
let page = s3.list_all("photos/", None)?;
s3.upload("video.mp4", &video, &UploadOptions::default())?;   // multipart
let url = s3.presign(Method::Get, "photos/a.jpg", 3600)?;
let resp = s3.raw(RawRequest { /* any S3 operation */ })?;
```

## Sync engine

| Concept | What it means |
|---|---|
| Revision | One version of one path: file, directory, symlink or tombstone (a delete). Never overwritten. |
| Journal | Each client appends commits to its own sequence under `.bucketkeep/journal/<client>/`, so writers never contend. |
| Heads | The revisions of a path nobody has superseded. More than one head is a conflict. |
| Hybrid logical clock | Orders revisions across machines. Revisions are stamped with the server's clock once a response has shown it, so a wrong local clock cannot win last-writer-wins; a commit more than a day ahead of the server is not followed. |
| Blobs | Content over 4 KiB is split by content-defined chunking and stored once per chunk. |

### Conflicts

`ReplicaOptions::policy` decides what happens when two replicas change a path concurrently:

| Policy | Result |
|---|---|
| `LastWriterWins` (default) | The newest write shows; the others stay in history. |
| `KeepBoth` | The newest write keeps the path; the others become `name (conflict <client> <time>).ext` copies. Every replica computes the same names. |
| `Manual` | `conflicts()` lists them; settle each with `resolve(path, Choice::Keep(rev) / Write(bytes) / KeepBoth)`. |

`prefer_edit` (on by default) makes an edit win over a concurrent delete. Nothing is ever lost:
every losing revision stays in `history()` until compaction's retention drops it.

### Maintenance

```rust
use bucketkeep::sync::{CompactOptions, Retention};

// Snapshot the state, prune journal entries the previous snapshot covered, keep two snapshots.
replica.compact(&CompactOptions { retention: Retention { keep_last: Some(20), keep_newer_than_ms: None } })?;
// Delete unreferenced chunks older than the grace period (at least 12 hours).
replica.gc(24 * 3600 * 1000)?;
```

Both run under an advisory lease (`.bucketkeep/leases/compact.json`, taken with conditional
writes where the store supports them), so only one replica does maintenance at a time.

### Options

| `ReplicaOptions` field | Default | Effect |
|---|---|---|
| `prefix` | `""` | Keep everything under this folder of the bucket. |
| `policy`, `prefer_edit` | LWW, `true` | Conflict handling. |
| `inline_max` | 4096 | Content up to this size lives in the journal record. |
| `chunk_params` | 256 KiB / 1 MiB / 4 MiB | Chunk sizes (min/avg/max). |
| `encryption` | none | `EncryptionKey::from_bytes` or `from_passphrase`: journal, snapshots, blobs and logs are sealed with ChaCha20-Poly1305 and blob names are keyed hashes. The bucket then holds no paths, names or content in the clear. |
| `oplog` | `false` | Write a JSON-lines log of every S3 call and engine operation under `.bucketkeep/logs/<client>/<session>/`. Never headers, credentials or content. |
| `mirror` | `false` | Also keep each file's current content as a plain object at its own path, for tools that read the bucket directly. Not available with encryption. |

### Bucket layout

```
<prefix>/.bucketkeep/
  format.json                       layout version, encryption marker
  journal/<client>/<seq>.json       commits, one sequence per client
  blobs/<aa>/<content id>           content chunks
  snapshots/<hlc>-<client>.json     folded state + journal cursors
  leases/<name>.json                maintenance leases
  staged/<client>.json              chunks uploaded but not yet pushed (kept by gc)
  logs/<client>/<session>/<n>.jsonl operation log (optional)
```

## Syncing a folder

For an iCloud/Drive-style client, `bucketkeep::fs` (native targets) scans a directory, plans a
three-way merge against the replica and the last agreed state, and applies it:

```rust
use bucketkeep::fs::sync_tree;
use bucketkeep::sync::BaseIndex;

let mut base = BaseIndex::default();               // persist with base.to_json()/from_json()
let report = sync_tree(Path::new("/Users/me/Bucket"), &mut replica, &mut base)?;
```

Local and remote edits flow both ways; an edit beats a delete; both sides editing makes a
conflict copy; paths that differ only in case are reported, not overwritten. Downloads are
written to a temporary file and renamed into place, writes never go through a symlinked
directory, and symlinks pointing out of the tree are not created. Apps that walk their own
trees can use `sync::reconcile::plan` and `fs::apply` separately.

## WebAssembly

`bucketkeep-X.Y.Z.wasm` (target `wasm32-unknown-unknown`) exports:

| Export | Signature | Use |
|---|---|---|
| `bk_alloc` | `(len) -> ptr` | Get a buffer to write a request into. |
| `bk_free` | `(ptr, len)` | Free any buffer the module handed out. |
| `bk_call` | `(ptr, len) -> u64` | Run a JSON request; returns `ptr << 32 \| len` of the JSON answer. |
| `bk_version` | `() -> u64` | The version string, packed the same way. |

It imports two functions from module `bucketkeep_host`:

| Import | Signature | Contract |
|---|---|---|
| `http_send` | `(ptr, len) -> u64` | Read `{method, url, headers, body_b64}`, perform the request, write `{status, headers, body_b64}` (or `{error}`) into a buffer from `bk_alloc`, return it packed. |
| `now_ms` | `() -> u64` | Milliseconds since the Unix epoch. |

Requests are `{"op": "...", "args": {...}}`; answers are `{"ok": true, "result": ...}` or
`{"ok": false, "error": {"kind", "message", ...}}`. Bytes travel as base64.

| Op | Args |
|---|---|
| `version` | none |
| `s3.prepare` | `config`, `now_ms`, `request {method, key?, query, headers, body_b64?}`: returns the signed request, no host call |
| `s3.parse` | `response {status, headers, body_b64}`, `error_in_body?`: maps S3 errors |
| `replica.open` | `config`, `options?`, `state_b64?` → `{handle}` |
| `replica.put` / `put_dir` / `put_symlink` | `handle, path, data_b64 / target, mtime_ms?, mode?, meta?` → `{rev}` |
| `replica.get` | `handle, path` or `handle, rev` → `{data_b64}` |
| `replica.stat` / `list` / `history` | `handle, path / prefix` |
| `replica.delete` / `rename` / `restore` | `handle, path / from, to / path, rev` |
| `replica.conflicts` / `resolve` | `handle` / `handle, path, choice: {"keep": rev} \| {"write_b64": …} \| "keep_both"` |
| `replica.pull` / `push` / `sync` / `pending` | `handle` |
| `replica.compact` / `gc` | `handle, keep_last?, keep_newer_than_ms?` / `handle, grace_ms` |
| `replica.export_state` / `close` | `handle` |

`config` is `{client_id, endpoint, bucket, access_key_id, secret_access_key, session_token?,
region?, addressing?, insecure_http?}`; `options` mirrors `ReplicaOptions` (`policy` is `last_writer_wins`,
`keep_both` or `manual`; `encryption_key_b64` or `passphrase {text, salt_b64, iterations?}`).

`http_send` is synchronous. Hosts with blocking HTTP (wasmtime from Go, Python, Rust, .NET, the
JVM; wasm3; WAMR) implement it directly. JavaScript hosts either run the module in a worker
that blocks on `Atomics.wait` while the main thread fetches, or use `s3.prepare`/`s3.parse`
and send the requests themselves. `crates/bucketkeep-wasm/tests-js/run.mjs` is a complete Node
host.

## Security

See [SECURITY.md](SECURITY.md) for the threat model and how to report a vulnerability. In
short: no `unsafe` outside the WASM ABI shim, secrets are redacted in every `Debug`/`Display`,
compared in constant time and wiped on drop, plaintext HTTP to remote hosts is refused by
default, every chunk is verified against its hash on read, the XML, JSON and envelope parsers are
bounded and tested against input cut at every byte, and CI pins every action to a commit and attests every release.

## Development

```bash
just setup   # git hooks
just check   # everything CI runs: fmt, clippy, tests, wasm + node harness, lanekeep, typos, deny
```

Rules live in `lanekeep/` and are enforced locally and in CI: zero external dependencies,
`unsafe` only in `crates/bucketkeep-wasm/src/abi.rs`, secret-holding fields typed `Secret`,
tests named `outcome_when_condition` with Arrange/Act/Assert sections, pinned GitHub Actions.
Commits follow [Conventional Commits](https://www.conventionalcommits.org); the nightly release
reads them to pick the next SemVer version and write the changelog. See
[CONTRIBUTING.md](CONTRIBUTING.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT)
at your option.
