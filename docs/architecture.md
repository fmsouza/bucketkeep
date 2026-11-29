# Architecture

bucketkeep is **sans-IO**: the core builds signed HTTP requests and parses responses; a
`Transport` moves the bytes and a `Clock` tells the time. The same engine runs natively (with
`StdTransport` over `ureq` and `rustls`, behind the default `std-transport` feature, or the app's own HTTP client), against the in-memory `MemoryS3` in tests, and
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
| WASM | `bucketkeep-wasm` | JSON ops (`api.rs`) behind a four-function ABI (`abi.rs`). |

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
writes are not in a remote journal in the form the app saw them. It is saved in the same blob as
the revisions and cursors, so it is exactly as durable as the folded state. It keeps the newest
`change_feed_limit` entries; `Cursor` is `<feed id>.<entry number>`, where the feed id changes
when the state is recreated, so a cursor from lost state is refused instead of silently skipping.
