# bucketkeep — design

Date: 2026-11-29. Status: approved by delegation (the owner asked for design and build without
check-ins; every call below is the builder's, and is marked where it was a judgement call).

## Intent

Apps that want "an S3 bucket as my backup / sync storage" keep re-implementing the same hard
parts: SigV4 signing, listing and paging, multipart, conditional writes, revision history,
conflict detection and resolution, and an audit trail. lightcraft-mobile did exactly that in
its `s3` and `sync` crates. bucketkeep is that logic, once, as a library:

1. **Now:** lightcraft-mobile's backend side swaps its hand-written S3 + sync crates for
   bucketkeep.
2. **Later:** a desktop client in the style of iCloud Drive / Google Drive syncs a local folder
   tree against a bucket, through the same engine.

It ships as a Rust library **and** as a WebAssembly module any language with a WASM runtime can
load (Node, Python, Go, Swift, Kotlin, browsers).

## Goals

- Connect to any S3-compatible service with: client ID, endpoint URL, bucket, access key ID,
  secret access key (+ optional session token and region).
- Typed coverage of the S3 API that S3-compatible servers implement, plus a signed raw-request
  escape hatch so the *whole* S3 API is reachable.
- A sync engine on top: revisions, history, restore, conflict detection, deterministic conflict
  resolution, deletes as tombstones, moves, content-addressed and chunked blobs, snapshots,
  garbage collection, leases.
- Optional operation log per connection, written into the bucket under `.bucketkeep/`.
- What a filesystem sync client needs: file / directory / symlink kinds, POSIX mode, mtime,
  case-collision detection, local-vs-remote reconciliation into a plan, resumable chunked
  transfer, conflict copies.
- Zero dependencies: `std`, `core`, `alloc` only. No crates.io dependency in any build, test or
  dev graph.
- Every behaviour has a test, written first.

## Non-goals

- A network daemon. "Server" in the brief means the server *side* of an app (the backend that
  talks to S3); bucketkeep is a library that backend links. (Builder's call.)
- TLS. A std-only crate cannot do TLS safely; writing a TLS stack by hand would be the opposite
  of "deep security". HTTPS is the host's job through a `Transport` (see Approaches).
- Being an S3 *server*. bucketkeep is a client.
- Unicode normalization (NFC/NFD) of paths: std has no tables. Paths are stored byte-exact;
  case-insensitive collisions are detected with std's Unicode lowercase.

## Anti-goals (would be a failure even if it works)

- Silent data loss: a concurrent edit that disappears with no revision left to restore.
- Credentials leaving memory in `Debug` output, logs, the operation log, errors or panics.
- Sending credentials over plaintext to a non-loopback host without an explicit opt-in.
- Panics on hostile input (XML, JSON, HTTP, WASM ABI).
- A dependency sneaking in.

## Constraints

- Rust edition 2024, MSRV 1.95, toolchain pinned (`rust-toolchain.toml`).
- `#![forbid(unsafe_code)]` in the core crate. `unsafe` exists only in the WASM ABI shim, in one
  file, each block with a `// SAFETY:` comment, enforced by lanekeep.
- `wasm32-unknown-unknown` must build from the same core: no `SystemTime`, no sockets, no
  threads, no fs in the core's portable surface; those live behind std-only modules.
- Conventional commits, semver, nightly release with version computed from commits, changelog
  per release (git-cliff, as in portavia).
- Public GitHub repository `fmsouza/bucketkeep`, GitHub Actions for CI/CD; pinned action SHAs.
- lanekeep enforces project patterns, in pre-commit and CI.

## Approaches considered

| Approach | Trade-off | Verdict |
|---|---|---|
| **A. Sans-IO core + pluggable `Transport`** — the core builds signed `HttpRequest`s and parses `HttpResponse`s; something else moves bytes. Rust users get a blocking `Transport` trait (bucketkeep ships a std plain-HTTP one for loopback/MinIO/TLS-terminating proxies); WASM imports one host function `http_send`. Single S3 ops are also exported as pure `prepare`/`parse` pairs for async hosts. | No HTTPS out of the box in Rust without the host bringing a client (one-screen adapter for `ureq`/`reqwest`/`hyper` in the README). | **Chosen.** Only design that satisfies zero-deps, WASM and real security at once. |
| B. Hand-written TLS 1.3 over `std::net` | Out-of-box HTTPS. Thousands of lines of unaudited crypto/protocol; doesn't work in WASM anyway. | Rejected: contradicts "deep security". |
| C. Async core (`Future`-based) | Natural for async hosts. Needs an executor (no deps → hand-rolled), and the WASM ABI cannot carry Rust futures. | Rejected: complexity for no portability gain. The `prepare`/`parse` layer covers async hosts. |

Sync model alternatives:

| Approach | Trade-off | Verdict |
|---|---|---|
| **Append-only journal + revision DAG** — immutable journal entries, keyed by hybrid logical clock, each carrying revision records with parent links; heads computed per path; snapshots compact the journal. | Needs no locks or conditional writes for correctness; works on every S3-compatible store; conflicts are a *fact of the DAG*, not a race. Reads must fold the journal (snapshots bound it). | **Chosen.** |
| Mutable per-path head objects updated with `If-Match` CAS | Simple reads. Requires conditional writes (not universal across S3-compatibles); a failed CAS still needs a merge story. | Used only as an optimization for leases, never for correctness. |
| Single mutable manifest | Simplest. Every writer races on one object; lost updates without CAS. | Rejected. |

## Architecture

Workspace with two crates:

- `crates/bucketkeep` — the library (`rlib`). `#![forbid(unsafe_code)]`.
- `crates/bucketkeep-wasm` — `cdylib` for `wasm32-unknown-unknown`; JSON-over-linear-memory ABI.

Core modules (each with its own unit tests):

| Module | Content |
|---|---|
| `crypto` | SHA-256, HMAC-SHA256, HKDF, PBKDF2, MD5 (S3 `Content-MD5` only), ChaCha20-Poly1305 (RFC 8439), constant-time compare, zeroize-on-drop secret buffer. Tested against FIPS 180-4, RFC 4231, RFC 5869, RFC 6070-style, RFC 1321, RFC 8439 vectors. |
| `encoding` | hex, base64 (std + url-safe), RFC 3986 percent-encoding as SigV4 needs it. |
| `json` | Strict RFC 8259 parser (depth and size limits, no duplicate keys) and writer. |
| `xml` | Minimal, safe XML reader for S3 responses: no DTD, no external entities, only the five predefined entities and numeric char refs, depth/size limits. XML writer with escaping. |
| `time` | UTC civil date ⇄ Unix seconds, ISO-8601 basic/extended, RFC 7231 HTTP-date. `Clock` trait (std `SystemClock`, `FixedClock` for tests; WASM host supplies time). |
| `http` | `HttpRequest`/`HttpResponse` model, header map (case-insensitive), `Transport` trait, std HTTP/1.1 client (`std::net`, plain HTTP, content-length + chunked, timeouts, size caps, refuses non-loopback plaintext unless `allow_insecure_http`). |
| `sigv4` | Canonical request, string-to-sign, signing-key derivation (cached per day/region), header auth, presigned URLs (query auth), `UNSIGNED-PAYLOAD` / streaming hash choice. Tested against AWS's published SigV4 test-suite vectors. |
| `s3` | `Config` (client id, endpoint, bucket, region, credentials, path-style vs virtual-host, insecure-http opt-in), `S3Client<T: Transport>`, typed request/response for each operation, `S3Error` parsed from XML error bodies, retry policy (idempotent ops only, exponential backoff with injected sleeper). |
| `sync` | Engine: HLC, ids, path rules, chunker (FastCDC), blob store, journal, snapshot, state fold, conflict policies, history/restore, oplog, lease, GC, reconcile (FS plan). |
| `fs` (std only) | Local folder scanner and plan applier for the FS sync use case. |
| `testing` (feature `testing`, also used by own tests) | `MemoryS3`: an in-process S3-compatible server implementing `Transport`, with SigV4 verification, listing, multipart, conditional writes, versioning toggles, fault injection. |

### S3 coverage

Typed: ListBuckets, CreateBucket, DeleteBucket, HeadBucket, GetBucketLocation,
Get/PutBucketVersioning, Get/Put/DeleteBucketTagging, Get/Put/DeleteBucketPolicy,
Get/Put/DeleteBucketCors, Get/Put/DeleteBucketLifecycle(Configuration), Get/PutBucketEncryption
(raw XML documents for the configuration bodies), ListObjectsV2 (+ paginator), ListObjects (v1),
ListObjectVersions, HeadObject, GetObject (range, conditional, version id), PutObject
(conditional `If-Match`/`If-None-Match`, metadata, content-type, checksum, storage class, SSE
headers), CopyObject (metadata directive, conditional copy-source), DeleteObject (version id),
DeleteObjects (batch, Content-MD5), Get/Put/DeleteObjectTagging, Get/PutObjectAcl (raw),
GetObjectAttributes, CreateMultipartUpload, UploadPart, UploadPartCopy,
CompleteMultipartUpload, AbortMultipartUpload, ListParts, ListMultipartUploads, presigned
GET/PUT/HEAD/DELETE URLs. Anything else: `S3Client::raw(RawRequest)` signs and sends any
method/path/query/headers/body, so every S3 API call is reachable.

### On-bucket layout

All under an optional `prefix` (namespace inside the bucket), then `.bucketkeep/`:

```
.bucketkeep/format.json                      layout version + engine id; written once (If-None-Match)
.bucketkeep/blobs/<aa>/<hash>                content-addressed chunks (immutable)
.bucketkeep/journal/<client>/<seq:016>.json   one commit: a batch of revision records (immutable;
                                             each client writes only its own keys)
.bucketkeep/snapshots/<hlc>-<client>.json    folded state + every client's cursor (immutable)
.bucketkeep/leases/<name>.json               advisory leases (conditional writes when available)
.bucketkeep/imports/<id>.json                 once-only marker of a history import (see below)
.bucketkeep/logs/<client>/<session>/<seq>.jsonl  optional operation log segments
```

The user's own data never lives outside `.bucketkeep/` unless the app asks for **mirror mode**
(builder's call, off by default): heads are also materialized as plain objects at their logical
key so the bucket is browsable without bucketkeep. Mirror objects are derived, never read back
as truth.

`<hash>` is `sha256(chunk)` in hex, or `HMAC-SHA256(key_id_key, chunk)` when encryption is on,
so a bucket reader cannot confirm a known file's presence.

### Clocks and ids

- **HLC** (hybrid logical clock): `(physical_ms: u64, logical: u32)`, encoded as 13-digit base-36
  fixed width + 6-digit logical so lexicographic order is time order; ties break on client id.
  Physical time is `max(local clock, server Date header, last observed)`.
- **Client id:** caller-supplied, validated `[A-Za-z0-9_-]{1,64}`.
- **Revision id:** `<hlc>-<client>-<n>`, globally unique without randomness.

### Revision records and the DAG

```json
{ "rev": "…", "path": "photos/a.jpg", "parents": ["…"], "kind": "file|dir|symlink|tombstone",
  "size": 123, "chunks": ["<hash>", …], "inline": null, "content_hash": "<sha256 of whole content>",
  "mtime_ms": 0, "mode": 420, "target": null, "meta": {"k":"v"}, "moved_from": null,
  "client": "…", "hlc": "…" }
```

A commit (journal entry) groups records written together. Parents = the heads the writer had
seen for that path. A path's **heads** are its revisions no other revision names as parent.
One head: clean. Several: **conflict**.

**Imported history.** `Replica::import` writes revisions that keep their original `client` and
`hlc`, in commits of the importer's own journal marked `"imported":true`; only a marked commit may
hold revisions of other clients. An imported revision's number is derived from its client, clock,
path and content (always at least 2^52, so it never meets a replica's own counter), so the same
entry always names the same revision and re-importing it is a no-op. Parents are the path's older
heads. Clocks are capped at the server time when the import started plus 24 h. The marker
`imports/<id>.json` (sealed when encrypted) is `in_progress` with an owner and a lease expiry, then
`done`; it is created with `If-None-Match` where the store has it, taken over with `If-Match` when
its lease lapsed, and never touched by compaction or GC.

### Conflict resolution

Policies (per engine, overridable per call):

- `LastWriterWins` (default for app data): winner = max `(hlc, client)`; deterministic, so every
  replica converges without writing anything. Losers stay in history.
- `KeepBoth` (default for FS sync): the winner keeps the path; each loser is re-committed as a
  conflict copy `name (conflict <client> <yyyy-mm-dd hh-mm-ss>).ext`, then the conflict is
  closed by a merge revision. Deterministic naming, so two replicas resolving concurrently
  produce the same copy names and the duplicate merges collapse.
- `PreferEdit` modifier: an edit beats a concurrent delete (default on).
- `Manual`: conflicts surfaced; the app calls `resolve(path, Resolution)` which writes a merge
  revision naming all heads as parents.

### Reading the journal

Each client appends to its own `journal/<client>/` with a contiguous sequence number, so no two
writers ever touch the same key and no listing depends on clocks (lesson from lightcraft-mobile,
which uses the same per-device layout). Pull lists the client prefixes, then each client's keys
`start-after` that client's cursor. A cursor only advances over a **contiguous** run: a missing
or unreadable seq stops that client's cursor and is retried next pull (lightcraft-mobile skips it
forever, which loses changes). Push always pulls first.

Clone detection: before writing `seq N` the writer uses `If-None-Match: *` when the store
supports it, or a HEAD otherwise; an existing object with different content means two machines
share a client id (a copied state folder) → `Error::ClientIdClash`, never a silent overwrite.

Clock sanity: the HLC's physical part is `max(local, server Date, observed)`, but an observed
HLC more than 24 h ahead of the server's `Date` is reported as skewed and **not** followed, so a
device with a clock in the future cannot win every conflict forever.

New replicas start from the newest snapshot (which records every client's cursor) and read each
journal after those cursors. A replica whose cursor points below the first seq still present for
a client (pruned by compaction) re-bootstraps from the snapshot.

### Inline content

Revisions whose content is at most 4 KiB (builder's call) carry it inline (base64) instead of a
blob, so the record/field-level sync lightcraft-mobile needs (one small value per `uid/field`
path, last-writer-wins) costs one journal write per commit, not one PUT per field.

### Compaction and GC

Under a lease (`leases/compact`), a client writes a snapshot of the fold, then deletes journal
entries at or below the cursors of the *previous* snapshot (one snapshot of slack, so a replica
that just read the older snapshot still finds its journal tail). Blob GC is mark-and-sweep against the newest
snapshot + journal tail; only blobs unreferenced *and* older than a grace period (default 24 h)
are deleted, so in-flight uploads are never collected. Retention policy (keep last N revisions,
or revisions newer than D) applies inside compaction; the head of every path is always kept.

Leases use `PUT If-None-Match: *` and `If-Match` renew when the store supports conditional
writes (probed once, cached in local state). Without them, a lease is best-effort and compaction
stays safe because it is idempotent and conservative (only deletes what an older snapshot also
covers).

### Encryption (optional)

ChaCha20-Poly1305 per object, keys from HKDF-SHA256 over a 32-byte master key (or PBKDF2 from a
passphrase, 600k iterations default). No randomness source is assumed (WASM has none): the
96-bit nonce is `HKDF(master, info = object key ‖ write id)` where the write id is the writer's
unique `hlc-client`, stored in the envelope header (`BK1 ‖ write id ‖ ciphertext ‖ tag`). Every
write of every key therefore has its own nonce; content-addressed blobs use the content hash as
write id, so identical plaintext gives identical ciphertext (that is the dedupe) and different
plaintext never shares a nonce. Journal, snapshots and logs are encrypted; `format.json` and
leases are not (no user data). Paths never appear in plaintext in the bucket.

### Operation log

When enabled, every operation the engine performs on a connection (S3 call: method, key,
status, bytes, duration; engine op: put/delete/move/resolve/compact) is buffered and flushed as
JSON-lines segments under `logs/<client>/<session>/`. Credentials, signatures and object
contents are never logged (tested).

### Local state

`StateStore` trait (`MemoryStateStore`, std `FileStateStore` with atomic write-then-rename).
State: per-client journal cursors and pending gaps, own next seq, folded state, capability
probes, HLC. WASM hosts persist it via `export_state`/`import_state`.

### Public API (Rust)

```rust
let config = Config::new("client-1", "https://s3.example.com", "bucket", Credentials::new(ak, sk))?;
let s3 = S3Client::new(config, transport);           // raw S3
let mut replica = Replica::open(s3, ReplicaOptions::default(), MemoryStateStore::new())?;
replica.put("notes/a.md", b"hello", PutOptions::default())?;
replica.sync()?;                                     // pull + push + resolve per policy
let bytes = replica.get("notes/a.md")?;
let history = replica.history("notes/a.md")?;
replica.restore("notes/a.md", &history[0].rev)?;
let conflicts = replica.conflicts();
let plan = replica.reconcile(&local_entries)?;       // FS sync
```

### WASM ABI

Exports: `bk_alloc(len) -> ptr`, `bk_free(ptr, len)`, `bk_call(ptr, len) -> u64` (packed
ptr/len of a JSON response), `bk_version`. Imports (module `bucketkeep_host`): `http_send(ptr,
len) -> u64`, `now_ms() -> u64`. Requests are `{ "op": "...", "args": {...} }`; handles to
replicas are integers. Pure single-op exports via `bk_call` ops `s3.prepare` / `s3.parse` need no
imports to be called, so async hosts (browsers without JSPI) can drive single S3 calls
themselves. Bodies travel base64 in JSON (builder's call: simplicity over throughput; a
zero-copy body channel is future work).

## Testing

- TDD for every module; tests named `outcome_when_condition`, sectioned Arrange/Act/Assert
  (lanekeep-enforced, rules adapted from portavia).
- Published vectors for every crypto and signing primitive.
- `MemoryS3` drives all engine tests, including fault injection (dropped responses, 500s,
  eventual listing) and multi-replica concurrency scenarios.
- Property-style tests with a tiny deterministic PRNG (SplitMix64, in-tree): N replicas, random
  ops, random sync order → all converge to identical state, no revision lost.
- Fuzz-style hostile-input tests for XML/JSON/HTTP/ABI parsers (never panic).
- Integration test against a real MinIO in CI (service container, plain HTTP via the std
  transport); skipped locally when `BUCKETKEEP_MINIO_URL` is unset.
- WASM: built in CI and exercised by a Node test harness that implements `http_send` against
  `MemoryS3`-compatible responses.

## Release

- Conventional commits enforced by `committed` (local hook) and a PR-title check.
- Nightly workflow: if `main` has commits since the last `vX.Y.Z` tag and CI is green, compute
  the version with `git cliff --bumped-version`, bump `Cargo.toml`, commit
  `chore(release): vX.Y.Z`, tag, build artifacts, publish a GitHub Release whose body is the
  git-cliff changelog for that range, and update `CHANGELOG.md`.
- Artifacts: source crate (`cargo package`), `bucketkeep.wasm` (+ sha256), checksums, SBOM-free
  (no deps to list), build provenance attestation via `actions/attest-build-provenance`.
- crates.io publishing is wired but gated on a `CARGO_REGISTRY_TOKEN` secret existing.

## Security posture

- `forbid(unsafe_code)` in the core; WASM shim `unsafe` audited and confined.
- Secrets in a `Secret` type: no `Debug`/`Display` contents, zeroized on drop, compared in
  constant time.
- Plaintext HTTP refused for non-loopback hosts unless opted in.
- Parsers bounded (size, depth, counts) and panic-free on hostile input.
- Path validation rejects `..`, empty segments, NUL, control chars, absolute paths, keys over
  1024 bytes.
- Integrity: every downloaded chunk is re-hashed before use.
- CI: `cargo deny`, `cargo audit`, OpenSSF Scorecard, CodeQL for Actions, pinned action SHAs,
  least-privilege workflow permissions, `persist-credentials: false`, dependabot for actions.
- `SECURITY.md` with private reporting via GitHub security advisories.

## Left to the builder

Module-internal structure, exact error enum shapes, buffer sizes, chunker parameters
(defaults: min 256 KiB, avg 1 MiB, max 4 MiB), retry defaults, ABI op names beyond those listed.
