# Architecture

bucketkeep is **sans-IO**: the core builds signed HTTP requests and parses responses; a
`Transport` moves the bytes and a `Clock` tells the time. The same engine runs natively (with
`StdTransport` or the app's own HTTPS client), against the in-memory `MemoryS3` in tests, and
inside WebAssembly where the host provides both.

```
 app ─▶ sync::Replica ─▶ s3::S3Client ─▶ sigv4 ─▶ http::Transport ─▶ S3-compatible server
          │   ▲               │
          │   └─ fold, conflict, reconcile (pure)
          └─ StateStore (local state: cursors, pending changes, folded state)
```

| Layer | Modules | Notes |
|---|---|---|
| Primitives | `crypto`, `encoding`, `json`, `xml`, `time`, `rand` | In-tree, tested against published vectors, no dependencies. |
| HTTP | `http` | Request/response model, URL, header map, `Transport` trait, std HTTP/1.1 client. |
| S3 | `sigv4`, `s3` | SigV4 signing and presigning; typed operations; retry with skew correction; raw escape hatch. |
| Sync | `sync` | Revisions and per-client journals, HLC ordering, fold into heads, conflict policies, replica, snapshots and compaction, GC, leases, operation log, envelope encryption, three-way reconcile. |
| Local trees | `fs` | Native only: scan, apply, `sync_tree`. |
| WASM | `bucketkeep-wasm` | JSON ops (`api.rs`) behind a four-function ABI (`abi.rs`). |

## Why no dependencies

A storage engine that holds credentials and user data is a supply-chain target. Every primitive
bucketkeep needs is small and specified by a standard with test vectors, so it is implemented
here and audited once, rather than pulled in transitively. TLS is the exception: it is not
implemented at all, and HTTPS comes from the host's `Transport`.

## Data model

See the design spec for the record formats. In short, each client appends commits of revisions
to its own journal; folding every journal gives each path's heads; more than one head is a
conflict settled by the policy. Snapshots capture the fold plus every client's journal cursor so
old journal entries can be deleted, and garbage collection removes chunks no snapshot, journal
entry or local state references once they are older than a grace period.
