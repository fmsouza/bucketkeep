# Architecture

bucketkeep is **sans-IO**: the core builds signed HTTP requests and parses responses; a
`Transport` moves the bytes and a `Clock` tells the time. The same engine runs natively (with
`StdTransport` over `ureq` and `rustls`, behind the default `std-transport` feature, or the app's own HTTP client), against the in-memory `MemoryS3` in tests, against a plain folder through `S3Adapter<DirBackend>`, and
inside WebAssembly where the host provides both.

```
 app ─▶ sync::Replica ─▶ s3::S3Client ─▶ sigv4 ─▶ http::Transport ─▶ S3-compatible server
          │   ▲               │
          │   └─ fold, conflict, reconcile (pure)
          └─ StateStore (local state: cursors, pending changes, folded state)
```

| Layer | Modules | Notes |
|---|---|---|
| Primitives | `crypto`, `encoding`, `json`, `xml`, `time`, `rand` | Thin wrappers over RustCrypto, `serde_json` and `quick-xml`; `encoding`, `time` and `rand` are in-tree. |
| HTTP | `http` | Request/response model, URL, header map, `Transport` trait, native HTTP/1.1 and HTTPS client over `ureq` (feature `std-transport`, default-on; `--no-default-features` leaves only the sans-IO core and `Transport`). |
| S3 | `sigv4`, `s3` | SigV4 signing and presigning through `aws-sigv4`; typed operations; retry with skew correction (`TransportKind` says which transport failures retry); raw escape hatch. |
| Sync | `sync` | Revisions and per-client journals, HLC ordering, fold into heads, conflict policies, replica, snapshots and compaction, GC, leases, shared client metadata, operation log, envelope encryption, three-way reconcile. |
| Local trees | `fs` | Native only: scan, apply, `sync_tree`. |
| S3 adapter | `adapter` | `S3Adapter<B: ObjectBackend>`: a `Transport` that answers S3 requests from storage that is not an S3 server (`DirBackend`: a folder; `MemBackend` behind `testing::MemoryS3`). |
| WASM | `bucketkeep-wasm` | JSON ops (`api.rs`) behind a four-function ABI (`abi.rs`). |

## S3 adapter

Not a second storage engine: bucketkeep still speaks only S3, and `Replica` still talks to an
`S3Client`. `adapter::S3Adapter` is a `Transport` that parses each request the client builds and
answers it as S3 would (ListObjectsV2 and V1 listings with prefixes, delimiters and continuation
tokens, `If-None-Match: *` and `If-Match`, multipart uploads, range reads, `Content-MD5`, batch
deletes, S3 error documents), keeping the objects in an `ObjectBackend`. A backend only stores:
`get`, `head`, `put_atomic`, `put_if_absent`, `put_if_match`, `delete`, an ordered
`list(prefix, start_after, limit)` and staging for multipart parts; versions, tags and bucket
configuration are optional and answer `501`. Signatures are verified only when asked
(`set_verify_signatures`), against the credentials given to the adapter.

`DirBackend` maps `<bucket>/<key>` to `<root>/<bucket>/<key>`, so a folder can be copied to a
real bucket with `rclone` or `mc mirror` and keep working. Every write goes to a `.bk-tmp-*` file
beside its target and is renamed into place, so a crash leaves the old object or the new one and
a stray temporary file nobody lists. `put_if_absent` publishes the finished file with a hard
link (one winner among racing writers, no lock); `If-Match`, deletes and the fallback for
filesystems without hard links take an advisory lock on `<root>/.bk-lock`. Keys that could leave
the bucket folder, or that cannot be file names, are refused with `400`. ETags are the MD5 of the
content, computed on demand; content types, user metadata and tags are not kept. `MemoryS3` is
`S3Adapter<MemBackend>`, so the in-memory tests and the folder run one protocol implementation,
and the `Replica` and `S3Client` suites run against both (`*_suites_test.rs`).

## Dependencies

A storage engine that holds credentials and user data is a supply-chain target, and it is also
the last place for home-grown cryptography, signing or TLS. Standard primitives therefore come
from maintained, widely reviewed crates: RustCrypto for hashes, MACs, key derivation and AEAD,
`aws-sigv4` for request signing, `serde_json` and `quick-xml` for the wire formats, and `ureq`
with `rustls` for native HTTPS. Each is declared once in the workspace table and must be on the
reviewed list in `lanekeep/rules/approved-dependencies.rule.ts`; `cargo deny` checks the whole
graph for advisories, licenses and sources. The WebAssembly build leaves out the HTTP client:
there the host moves the bytes.

## Data model

See the design spec for the record formats. In short, each client appends commits of revisions
to its own journal; folding every journal gives each path's heads; more than one head is a
conflict settled by the policy. Snapshots capture the fold plus every client's journal cursor so
old journal entries can be deleted, and garbage collection removes chunks no snapshot, journal
entry or local state references once they are older than a grace period.

## Local state and batching

A replica keeps its cursors, unpushed revisions and the folded state in a `StateStore`. A store
holds one blob and, optionally, an append-only log after it (`StateStore::append` and
`load_appended`, default-off, so custom stores keep working and are saved whole every time).
`sync/persist.rs` decides per save:

- **Whole save**: the blob, with a new generation number. Used for the first save, by a store
  without a log, after compaction replaces the state, after a failed append, and when the log
  would otherwise outgrow the blob (at least 1 MiB), so the amortised cost of a save is
  proportional to what changed.
- **Append**: one record with the small fields in full (clock, counters, cursors, outbox, flags)
  and an ordered list of changes to the large collections: revisions folded in, staged,
  frozen into a commit, skipped, mirrored, and change feed entries. A save with nothing new writes nothing.

Opening replays the log over the blob. Each record names the generation of the blob it follows,
so records a crash left behind a newer whole save are ignored. `FileStateStore` keeps the log in
`<state>.log`, every record framed with its length and a SHA-256 prefix and synced to disk; a
torn or damaged tail is cut off on load, so a crash mid-append loses at most that record's
change (its caller had not yet been told it succeeded). State written before the log existed
loads unchanged. An older release cannot read a log, so do not downgrade a state folder that has
one.

`Replica::batch` and `put_many` stage any number of changes with one save and one staged-chunk
marker. `Replica::stage` (internal) takes ready-made revisions with any client and clock, which
is the hook the history import builds on.

## History import

`Replica::import` (`sync/import.rs`) streams an old system's history in through that hook: each
entry becomes a revision with its original client and clock, staged inside a batch and pushed as
one commit per 10 000 revisions (or 16 MiB of inline content), so progress is durable and a retry
resumes. The commits sit in the importer's own journal (no replica writes another's), marked
`"imported":true`, which is the only case where a commit may hold another client's revisions.
Revision numbers are derived from the entry, so the same entry is the same revision whoever
imports it. `imports/<id>.json` makes it once-only: created with `If-None-Match`, leased for
ten minutes and renewed while working, taken over with `If-Match` after a crash, then marked done.
Compaction and GC only look under `journal/`, `snapshots/`, `staged/` and `blobs/`, so they leave
`imports/` alone.

What still costs memory proportional to the paths: the folded `State` holds every revision ever
seen, with indexes by head and by path (a revision id is stored in four places), and a replica
opens by reading the whole blob (as JSON text, then a parsed tree, then the state; the first two
are freed before the engine starts). Whole saves serialise the state one revision at a time but
still build the full text. Listing, `stat` under a manual policy and conflict scans walk every
path. Compaction with a retention policy is what shrinks it.

## Change reporting

A pull folds revisions through `Replica::fold`, which notes, the first time a batch touches a path,
what that path showed (its winning non-deleted head). When the batch ends (after conflict
settlement, so copies and merges are part of it) only the touched paths are compared with what
they show now: the work is proportional to the changed paths. A path that shows the same
thing as before is dropped; a rename's delete is folded into the destination's `Moved`; the
rest is sorted by (hlc, client, rev, path), so every replica lists the same changes the same way.
Settlement writes reach the tracker through `apply_resolution`, the one place that stages them.

The result goes two places: `SyncReport::changes` and the feed in the local state
(`sync/changes.rs`). The feed is local rather than derived from the journals because compaction
prunes journals, a journal cannot say what a path showed before, and local edits and settling
writes are not in a remote journal in the form the app saw them. It is saved with the rest of the
local state: whole in the blob, and as one `feed` operation (the new entries and how many old ones
the limit dropped) in the same appended record as the revisions they describe, so it is exactly as
durable as the folded state and costs O(change) per save. A pull's saves wait for the pull's one
save, after its changes reached the feed; `Replica::batch` and `put_many` report all their changes
as one `Origin::Local` append. It keeps the newest
`change_feed_limit` entries; `Cursor` is `<feed id>.<entry number>`, where the feed id changes
when the state is recreated, so a cursor from lost state is refused instead of silently skipping.
