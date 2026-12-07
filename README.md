# bucketkeep

Turn any S3-compatible bucket into revisioned, conflict-aware backup and sync storage. Your app
(or its backend) links bucketkeep and stops hand-writing the sync logic: revisions, history and
restore, conflict detection and resolution, deletes and moves, chunked deduplicated content,
snapshots, garbage collection, encryption and an optional audit log of every operation, all
kept inside the bucket.

- **Maintained building blocks.** Cryptography from RustCrypto (`sha2`, `hmac`, `hkdf`,
  `pbkdf2`, `md-5`, `chacha20poly1305`), signing from `aws-sigv4`, JSON from `serde_json`, XML
  from `quick-xml` and HTTPS from `ureq` with `rustls` (behind the default `std-transport` feature). Every external crate is on a reviewed
  list that lanekeep and `cargo deny` enforce.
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
bucketkeep = { git = "https://github.com/fmsouza/bucketkeep", tag = "v0.4.1" }
```

The default `std-transport` feature brings `StdTransport` (and with it `ureq` and `rustls`). An
app that supplies its own `Transport` can leave all of that out:

```toml
[dependencies]
bucketkeep = { git = "https://github.com/fmsouza/bucketkeep", tag = "v0.4.1", default-features = false }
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

`StdTransport` (feature `std-transport`, on by default) speaks HTTP/1.1 and HTTPS through `ureq`, with TLS from `rustls` and the Mozilla
root certificates. Whatever the transport, the client refuses plain `http://` to non-loopback
hosts unless `Config::with_insecure_http()` (WASM: `"insecure_http": true`) allows it.

To send requests through a client your app already has (a proxy-aware stack, custom roots,
mTLS), implement `Transport` instead. Send every header as given, since they are signed:

```rust
use bucketkeep::http::{HttpRequest, HttpResponse, Transport};

struct MyClient(/* ... */);

impl Transport for MyClient {
    fn send(&mut self, req: &HttpRequest) -> bucketkeep::Result<HttpResponse> {
        // Send req.method, req.url.to_string(), every req.headers.iter() pair and req.body,
        // then return HttpResponse { status, headers, body }.
        Err(bucketkeep::Error::Unsupported(format!("not wired yet: {}", req.url)))
    }
}
```

### Transport errors

A failed exchange is `Error::Transport { kind, detail }`. `kind` is a `TransportKind`
(`NoNetwork`, `Lookup`, `Refused`, `TimedOut`, `Interrupted`, `Tls`, `TooLarge`, `Cancelled`,
`Other`; the enum is `#[non_exhaustive]`), so an app can say "check your connection" or "fix the
certificate" without parsing text. `Error::transport_kind()` reads it from any `Error`. The client
retries every kind except `Tls`, `TooLarge` and `Cancelled`, which `is_retryable()` also excludes.
How long it keeps trying is the `Config`'s `RetryPolicy` (`Config::with_retry`): the default makes
4 attempts within about a second, right for calls someone is waiting on; `RetryPolicy::patient()`
makes 10 over 75–150 s, for background sync that should ride out a blip or a proxy restart.
A call stopped through its `CancelToken` (see [Progress and cancellation](#progress-and-cancellation))
fails with `Error::Cancelled`; a transport that reports `TransportKind::Cancelled` is mapped to it.
A custom `Transport` builds its failures with `Error::transport(kind, detail)`; a WASM host may
add `"kind": "timed_out"` (any name `TransportKind::as_str` gives) next to `"error"` in its
answer, and error objects report it as `transport_kind`.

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

### Importing existing history

`Replica::import(id, entries)` brings an older system's history in with its original clocks and
clients, so `history()` shows who changed what and when and last-writer-wins follows the old
order. `entries` is an iterator of `ImportEntry { path, content, original_client, hlc_ms,
mtime_ms, meta }` (`ImportEntry::file`, `dir`, `symlink`, `tombstone`), read one at a time and
written as few commits as possible. Feed each path's entries oldest first for a clean chain.

```rust
let entries = old_log.map(|e| ImportEntry::file(&e.path, e.data, ClientId::new(&e.device).unwrap(), e.ms));
let report = replica.import("legacy-2026", entries)?;
// report.outcome: Imported, AlreadyDone (another device did it), or InProgress { owner, expires_ms }
```

The `id` is yours and the same on every device. The first replica to call it takes the marker
`.bucketkeep/imports/<id>.json` and does the work; the others get `AlreadyDone` without their
iterator being read (call `sync` to receive the history) or `InProgress` while it runs, and
retry. A crashed import's marker lapses after ten minutes and the next caller takes over,
skipping the entries already there. Clocks more than a day past the server's time are capped, and
the importing replica's own clock moves past the largest imported one.

### Many small files

Each `put` saves the local state. For a batch, stage everything and save once:

```rust
replica.put_many(&[("a/1", b"one".to_vec(), PutOptions::default()), ("a/2", b"two".to_vec(), PutOptions::default())])?;
replica.batch(|b| {
    b.put("a/3", b"three", PutOptions::default())?;
    b.delete("a/1")?;
    Ok(())
})?;
replica.push()?;   // writes the staged changes as few commits as the 10 000-revision limit allows
```

`FileStateStore` appends small records to `<state>.log` instead of rewriting the state file, so a
write costs the size of the change, not of the state; a custom `StateStore` can do the same by
implementing `append` and `load_appended`. A batch is not transactional: if the closure fails,
what it staged stays staged. The replica still keeps every revision in memory (see
`docs/architecture.md`).

### Conflicts

`ReplicaOptions::policy` decides what happens when two replicas change a path concurrently:

| Policy | Result |
|---|---|
| `LastWriterWins` (default) | The newest write shows; the others stay in history. |
| `KeepBoth` | The newest write keeps the path; the others become `name (conflict <client> <time>).ext` copies. Every replica computes the same names. |
| `Manual` | `conflicts()` lists them; settle each with `resolve(path, Choice::Keep(rev) / Write(bytes) / KeepBoth)`. |

`prefer_edit` (on by default) makes an edit win over a concurrent delete. Nothing is ever lost:
every losing revision stays in `history()` until compaction's retention drops it.

#### Your own rules

For anything the three policies cannot say, install a resolver in `ReplicaOptions::resolver`. A
pull asks it about every path whose heads disagree, and it answers with a `Decision`: `Keep(rev)`,
`Write(bytes)` (a merge), `Delete`, `KeepBoth`, `Defer` (leave it open for `resolve()`), or any of
those plus `ExtraWrite`s made in the same commit. `Resolvers` routes paths to resolvers by glob or
folder, and `lww()`, `keep_both()`, `prefer_delete()`, `prefer_edit()` and `manual()` are the
built-in policies as building blocks.

```rust
use bucketkeep::sync::resolver::{lww, prefer_delete};
use bucketkeep::sync::{ConflictContext, Decision, ExtraWrite, Kind, Resolvers};

// Keep the newest edit and the losing one under versions/<path>/<client>-<time>.
fn keep_loser_as_version(c: &ConflictContext<'_>) -> bucketkeep::Result<Decision> {
    let newest = c.deterministic_tiebreak();
    let mut extra = Vec::new();
    // Only files have content to keep; a losing delete has none.
    for loser in c.heads.iter().filter(|h| h.rev != newest.rev && h.kind == Kind::File) {
        let name = format!("versions/{}/{}-{}", c.path, loser.client, loser.hlc.physical_ms);
        extra.push(ExtraWrite::new(&name, c.content(&loser.rev)?)?);
    }
    Ok(Decision::Keep(newest.rev.clone()).with(extra))
}

let options = ReplicaOptions {
    resolver: Some(Box::new(
        Resolvers::new()
            .on("photos/*/develop.json", keep_loser_as_version)
            .on("photos/*/deleted", prefer_delete())
            .fallback(lww()),
    )),
    ..ReplicaOptions::default()
};
```

`ConflictContext` carries the path, every head (`heads`), the nearest common ancestor when the
history has one (`base`, for three-way merges) and `content(&rev)` to read any of their content on
demand. `SyncReport::settled` lists each decision (`path`, `decision`, `winner`, `losers`) once.
A resolver must be **deterministic**: the same heads and content must give the same decision on
every replica, with no wall clock or randomness, because replicas settle the same conflict
independently. `Keep` and `Delete` write nothing when the outcome is what every replica already
shows (the last writer, with `prefer_edit` deciding edit against delete); anything else is one
revision whose parents are all the heads, and extra writes that already show the same content are
skipped, so replicas settling the same way never pile up copies. If two replicas write different
merges at once, those merges are a conflict again and the resolver sees them as the heads. A
conflict settled without a write stays a fork in history; the replica remembers (in memory) that
it decided, so after a restart it is decided and reported once more.
A resolver that returns an error fails the pull (nothing is saved and the next pull asks again),
so return `Defer` for a conflict you cannot decide rather than an error. `base` is what this
replica's history holds: a replica that loaded a snapshot or compacted old history may have no
common ancestor where another has one, so a merge should cope with `base` being `None`.
Options holding a resolver cannot be cloned.

### What changed

`sync()` (and `pull()`/`push()`) returns `SyncReport::changes`: one `Change { path, kind, rev,
previous, client, hlc, origin }` for every path whose visible state changed during the pull, in
clock order. `kind` is `Added`, `Modified`, `Deleted` or `Moved { from }` (a rename is one change,
not a delete plus an add). Remote commits, snapshot adoption and conflict settlement all count; a
path that ends up showing what it showed before (a losing remote edit, a merge that copies the
winner) is not listed. The cost is proportional to the paths that changed, not to the size of the
namespace.

```rust
let mut cursor = Cursor::parse(&saved_cursor_text)?;    // or replica.change_cursor() on first run
let (changes, next) = replica.changes_since(&cursor)?;  // survives a crash: it reads saved state
apply_to_disk(&changes)?;
save(next.as_str());                                    // only after applying
```

The same changes are kept in a feed inside the local state, written by the same atomic save as the
folded revisions, so a crash between `sync()` and applying its changes loses nothing, and a pull
that crashed before saving simply runs again without leaving duplicates. The feed also records
the app's own `put`/`delete`/`rename`/`restore`/`resolve` as `Origin::Local` (`Remote` is what a
pull brought, including the copies and merges that settle a conflict). It keeps the newest
`change_feed_limit` entries (10 000); a cursor older than that, or from other state (the state
was lost), fails with `Error::CursorExpired`: rescan with `list("")`, and continue from a
`change_cursor()` taken before the scan. State saved before this feed existed starts with an empty
one: its existing files are not in it, so rescan once.

### Progress and cancellation

Every call can report how far it got and be stopped, small files included. Both are off until
you ask: `ReplicaOptions::call` and `S3Client` carry a `CallOptions { progress, cancel }` whose
defaults do nothing, so existing code is unchanged.

```rust
use std::sync::Arc;
use bucketkeep::{CancelToken, ProgressEvent};

let cancel = CancelToken::new();
let opts = ReplicaOptions::default()
    .with_progress(Arc::new(|e: &ProgressEvent| {
        // e.op ("put", "sync", ...), e.path (file path or journal/snapshot key), e.phase
        // (Upload, Download, PullJournal, PushCommit, Compact, Gc, Request, Stage), e.done, e.total
        println!("{} {}: {}/{:?}", e.op, e.path, e.done, e.total);
    }))
    .with_cancel(cancel.clone());
let mut replica = Replica::open(s3, opts, store)?;

// From a "pause" button, another thread, or the progress callback itself:
cancel.cancel();   // the running call returns Error::Cancelled; cancel.reset() to run again
```

- **Events.** Every object (a file, a journal entry, a snapshot) reports `0 -> total`, and a file
  also after each chunk, so a 3 KiB file gives `0, 3072` and a 200 MB one gives a step per chunk.
  Operations without bytes (`delete`, `rename`, leases) report a start and an end. The replica
  reports its own steps; a receiver set on the `S3Client` (`with_progress`) additionally sees
  each request.
- **Where it stops.** The token is checked before every request, between chunks, inside the
  transport while bytes move (`Transport::send_cancellable`; `StdTransport` looks every 16 KiB,
  and a socket already blocked ends at `io_timeout`) and during retry back-off
  (`Sleeper::sleep_cancellable` wakes every 25 ms). A transport or sleeper written before this
  existed keeps compiling: the defaults check the token before sending and between slices of a wait.
- **Resuming.** A cancelled call leaves staged changes and the outbox as they were. The next
  `sync()` carries on: a commit is written once (an interrupted write is found and recognised, not
  repeated), a pull continues after the entries it already read, and chunks already uploaded are
  found in place.
- **Per call.** `replica.with_call(&CallOptions { progress, cancel }, |r| r.get("a"))` swaps the
  options for one call (also on `S3Client`); `get_with` and `put_with` are shorthands, and
  `set_call_options` replaces them for good. The replica puts its token on its S3 client next to
  the client's own: either stops it. Cleanup that must finish (releasing the maintenance lease,
  aborting a multipart upload, recording staged chunks, flushing the log) ignores the token.
- **Big files.** `put_reader(path, &mut reader, len, opts)` and `get_to(path, &mut writer)` move a
  file one chunk at a time (at most `chunk_params.max` bytes in memory; each chunk is checked
  against its hash before it is written), so a multi-gigabyte video never sits in memory. `put` and
  `get` are thin wrappers. `get_to` checks the whole file's hash after the last chunk: on an
  error, discard what the writer received.
- **Not reported.** Methods that only read the local state (`stat`, `list`, `history`,
  `conflicts`, `changes_since`, `pending`, `reconcile`) do no I/O and neither report nor cancel.
  `sync_tree` (the folder helper) still reads each file whole.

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
| `resolver` | none | Your own conflict resolution; replaces `policy` (see [Your own rules](#your-own-rules)). |
| `inline_max` | 4096 | Content up to this size lives in the journal record. |
| `chunk_params` | 256 KiB / 1 MiB / 4 MiB | Chunk sizes (min/avg/max). |
| `part_size` | 8 MiB | Snapshots, journal entries and logs larger than this go up as a multipart upload in parts of this size, so no request is bigger (proxies such as Cloudflare cap request bodies at 100 MB). At least 5 MiB on real S3. |
| `compress` | `false` | Compress snapshots and journal entries (zlib) before sealing and writing them. Every replica reads compressed and plain documents. Engines older than 0.4 cannot read compressed ones, so documents stay plain until every other client's record says it reads them (0.4 and later say so); clients that publish no record are not counted. |
| `encryption` | none | `EncryptionKey::from_bytes` or `from_passphrase`: journal, snapshots, blobs and logs are sealed with ChaCha20-Poly1305 and blob names are keyed hashes. The bucket then holds no paths, names or content in the clear. |
| `oplog` | `false` | Write a JSON-lines log of every S3 call and engine operation under `.bucketkeep/logs/<client>/<session>/`. Never headers, credentials or content. |
| `mirror` | `false` | Also keep each file's current content as a plain object at its own path, for tools that read the bucket directly. Not available with encryption. |
| `skip_damaged` | `false` | Step over a journal entry that is present but unreadable (corrupt, fails decryption, wrong client or sequence) instead of retrying it forever. It is recorded in the local state and listed once in `SyncReport::skipped`; that commit's changes are lost. Missing entries are still waited for. |
| `change_feed_limit` | 10 000 | Entries the change feed keeps for `changes_since`; older ones are dropped and cursors older than the oldest kept fail with `CursorExpired`. |
| `call` | no-op | `CallOptions { progress, cancel }`: the progress receiver and cancel token (see [Progress and cancellation](#progress-and-cancellation)); builders `with_progress` and `with_cancel`. |
| `client_info` | none | `ClientInfo { name, platform, app_version }`. Published to `.bucketkeep/clients/<client>.json` (sealed when encrypted) on the first sync after open, whenever it changes, and on each push that pushed something, with the server time as `last_seen`. `Replica::clients()` lists every client's record; `Replica::forget_client()` removes your own. A failed record write never fails the sync (the next push retries it). Compaction and GC leave these records alone. |

### Bucket layout

```
<prefix>/.bucketkeep/
  format.json                       layout version, namespace id, encryption marker
  journal/<client>/<seq>.json       commits, one sequence per client
  blobs/<aa>/<content id>           content chunks
  snapshots/<hlc>-<client>.json     folded state + journal cursors
  leases/<name>.json                maintenance leases
  staged/<client>.json              chunks uploaded but not yet pushed (kept by gc)
  clients/<client>.json             name, platform, app version, last seen (optional)
  imports/<id>.json                 once-only marker of a history import (optional)
  logs/<client>/<session>/<n>.jsonl operation log (optional)
```

### Finding and moving namespaces

`bucketkeep::sync::namespaces(&mut s3, "team/")` returns every prefix under the root that holds
a `.bucketkeep/format.json` (`["team/a", "team/b"]`; `""` is the bucket root). It runs one
delimiter listing per directory with pagination, searches up to 16 levels deep and does not
look inside a namespace, so a namespace nested in another is not reported.

Each namespace has a stable id in `format.json`, made when it is created (`Replica::namespace_id`).
A namespace created before ids existed gets one the first time a replica opens it: `format.json`
is rewritten with `If-Match` on the ETag just read, and a replica that loses the race adopts the
winner's id. Local state remembers the id, which lets it follow a namespace that was copied to
another prefix, bucket or endpoint: open it with the new `prefix` and the same state, and the
replica continues from its cursors, staged revisions and folded state without re-uploading
anything that already exists. Opening fails with `Error::NamespaceMismatch { expected, found }`
when the bucket holds a different namespace (also at the same prefix), and with `Error::State`
when the copy is behind the state (a journal the cursors point at is missing and no snapshot
covers it). State saved before ids existed still opens at its own prefix and learns the id,
but cannot be re-homed. If the credentials cannot write `format.json`, an old namespace still
opens, without an id. A copy that is kept alongside the original shares its id; the engine
cannot tell which one diverged, so move a namespace rather than forking it. When the endpoint
or bucket differs from the one the state last ran against, conditional-write support is probed
again. Encrypted namespaces cannot be moved by copying objects, because every
sealed object is bound to its key.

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

## A local cache

`bucketkeep::cache` keeps a folder of local copies within a byte budget when the bucket holds
the originals. It is generic: you list your cached files as `Entry`s (key, path, size, last-used
time, pinned), and decide per file whether it may go.

```rust
use bucketkeep::cache::{UsageRecord, plan, trim};
use bucketkeep::time::SystemClock;

let usage_file = Path::new("cache-usage.json");
let mut usage = UsageRecord::load(usage_file);   // missing or damaged reads as empty
usage.touch("photo-1", &SystemClock);            // when a file is opened

let entries = usage.entries(files);              // (key, path, size) -> Entry
let would_go = plan(&entries, budget);           // pure: least recently used first, never pinned
let report = trim(&entries, budget, &mut usage, |e| {
    // Your policy: Ok(()) to remove, Err(reason) to keep and try the next one.
    if bucket_holds(&e.key) { Ok(()) } else { Err("not uploaded yet".into()) }
});
usage.save(usage_file, &SystemClock)?;
```

`trim` stops as soon as the total fits, removes a file only if it still has the size you listed
(otherwise it keeps it and says why), counts a file that is already gone as removed, and forgets
removed keys in the record. `trim_with_progress` also calls you before each entry. The record is
one JSON file, replaced atomically. The planning and the record types build for WebAssembly;
reading, saving and trimming are native only.

## Storage without an S3 endpoint

A NAS share, an external disk or a folder another tool already syncs has no S3 endpoint. The
S3 adapter answers the requests `S3Client` builds from such storage, keeping the S3 object
layout, so everything above works unchanged:

```rust
use std::sync::Arc;
use bucketkeep::adapter::{DirBackend, S3Adapter};
use bucketkeep::s3::{Config, Credentials, S3Client};
use bucketkeep::time::SystemClock;

let server = S3Adapter::with_backend(DirBackend::new("/Volumes/share/bk")?, Arc::new(SystemClock));
server.create_bucket("notes");                       // the folder /Volumes/share/bk/notes
let config = Config::new("laptop", "http://127.0.0.1:9", "notes", Credentials::new("-", "-"))?;
let replica = Replica::open(S3Client::new(config, server), options, store)?;
```

Objects are files at `<root>/<bucket>/<key>`, written to a temporary file and renamed into place
(a crash never leaves a half-written object visible), so the folder can be uploaded to a real
bucket with `rclone` or `mc mirror` and a replica opened over S3 carries on. The one exception
to that layout: a path segment the host filesystem might not store (characters Windows forbids,
`<>:"|?*` and control characters; a trailing dot or space; device names such as `CON`) is saved
under a reversible `%XX` name, the same on every platform so the folder moves between systems
(`d<e>` is the file `d%3Ce%3E`); listings decode it, and an upload with `rclone` carries the
escaped name. Everything else, `%` in URL-encoded keys included, keeps its name. Two adapters (or
processes) over one folder converge: `If-None-Match` is decided by the filesystem and `If-Match`
by an advisory lock on `<root>/.bk-lock`. Limits: use a case-sensitive filesystem; ETags are
content MD5s computed when asked; content types, user metadata, tags, versions and bucket
configuration are not kept. `DirBackend` is native only (not built for `wasm32`); implement
`adapter::ObjectBackend` to put the same protocol over other storage.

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
| `http_send` | `(ptr, len) -> u64` | Read `{method, url, headers, body_b64}`, perform the request, write `{status, headers, body_b64}` (or `{error, kind?}`) into a buffer from `bk_alloc`, return it packed. |
| `now_ms` | `() -> u64` | Milliseconds since the Unix epoch. |

Requests are `{"op": "...", "args": {...}}`; answers are `{"ok": true, "result": ...}` or
`{"ok": false, "error": {"kind", "message", ...}}`. Bytes travel as base64.

| Op | Args |
|---|---|
| `version` | none |
| `s3.prepare` | `config`, `now_ms`, `request {method, key?, query, headers, body_b64?}`: returns the signed request, no host call |
| `s3.parse` | `response {status, headers, body_b64}`, `error_in_body?`: maps S3 errors |
| `namespaces` | `config`, `root_prefix?` → `{namespaces: [prefix, …]}` |
| `replica.open` | `config`, `options?`, `state_b64?` → `{handle}` |
| `replica.put` / `put_dir` / `put_symlink` | `handle, path, data_b64 / target, mtime_ms?, mode?, meta?` → `{rev}` |
| `replica.put_many` | `handle, entries: [{path, data_b64, mtime_ms?, mode?, meta?}]` → `{revs}`: one save for all |
| `replica.import` / `import_status` | `handle, id, entries: [{path, kind?: file\|dir\|symlink\|tombstone, data_b64? / target?, client, hlc_ms, mtime_ms?, meta?}]` → `{outcome: imported\|already_done\|in_progress, owner?, expires_ms?, imported, skipped, commits}` / `handle, id` → `{state: not_started\|in_progress\|done, …}` |
| `replica.get` | `handle, path` or `handle, rev` → `{data_b64}` |
| `replica.stat` / `list` / `history` | `handle, path / prefix` |
| `replica.delete` / `rename` / `restore` | `handle, path / from, to / path, rev` |
| `replica.conflicts` / `resolve` | `handle` / `handle, path, choice: {"keep": rev} \| {"write_b64": …} \| "keep_both"` |
| `replica.pull` / `push` / `sync` / `pending` | `handle` → the report includes `changes: [{path, kind: added\|modified\|deleted\|moved, from?, rev, previous?, client, hlc, origin: local\|remote}]` |
| `replica.changes_since` / `change_cursor` | `handle, cursor` → `{changes, cursor}` (fails with `cursor_expired` when the feed no longer reaches `cursor`; `"0"` is the start) / `handle` → `{cursor}` (set `options.change_feed_limit`) |
| `replica.clients` / `forget_client` | `handle` → `[{id, name, platform, app_version, last_seen_ms}]` / `handle` (set `options.client_info {name, platform?, app_version?}` to publish a record) |
| `replica.compact` / `gc` | `handle, keep_last?, keep_newer_than_ms?` / `handle, grace_ms` |
| `replica.export_state` / `close` | `handle` |

`config` is `{client_id, endpoint, bucket, access_key_id, secret_access_key, session_token?,
region?, addressing?, insecure_http?}`; `options` mirrors `ReplicaOptions` (`policy` is `last_writer_wins`,
`keep_both` or `manual`; `encryption_key_b64` or `passphrase {text, salt_b64, iterations?}`;
`resolvers` is `{routes: [{glob | prefix, resolver}], fallback?}` with built-in resolvers `lww`,
`keep_both`, `prefer_delete`, `prefer_edit` and `manual`, and sync reports carry `settled`). Custom
resolvers are Rust code and exist only natively.

Progress and cancellation are not exposed through `bk_call`: a call is one synchronous run of
the module, so nothing can reach it while it runs, and the host already owns the requests. The host
stops a call from inside `http_send` instead: answer with `{"error": "...", "kind": "cancelled"}`
and the call ends with error kind `cancelled` (`Error::Cancelled`), leaving the replica
resumable, exactly as a native cancellation does. A host that wants byte progress counts the bytes
of the requests it sends. `replica.put`/`get` hold whole files in memory (they are base64 in JSON
anyway).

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
