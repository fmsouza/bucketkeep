# bucketkeep Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A zero-dependency Rust library (and WASM module) that turns any S3-compatible bucket into a revisioned, conflict-aware backup/sync store.

**Architecture:** Sans-IO core: pure modules build signed HTTP requests and parse responses; a `Transport` trait moves bytes (std plain-HTTP impl, in-memory S3 for tests, host import in WASM). A sync engine on top keeps an append-only, HLC-keyed journal of revision records forming a per-path DAG.

**Tech Stack:** Rust 1.95 / edition 2024, std only. git-cliff, committed, lefthook, lanekeep, typos, cargo-deny, GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-11-29-bucketkeep-design.md`

## Global Constraints

- No crates.io dependency in `[dependencies]`, `[dev-dependencies]` or `[build-dependencies]` of any crate (lanekeep rule `bucketkeep/no-dependencies`).
- `#![forbid(unsafe_code)]` in `crates/bucketkeep`; `unsafe` only in `crates/bucketkeep-wasm/src/abi.rs`, every block preceded by `// SAFETY:`.
- Core must build for `wasm32-unknown-unknown`; std-only modules (`http::std_transport`, `time::SystemClock`, `fs`, `sync::state::FileStateStore`) behind `#[cfg(not(target_arch = "wasm32"))]`.
- Tests named `outcome_when_condition` (≤ 90 chars), bodies sectioned `// Arrange`, `// Act`, `// Assert`.
- No `unwrap()` outside tests; errors are typed (`bucketkeep::Error`).
- Secrets never in `Debug`/`Display`/logs; plaintext HTTP to non-loopback refused unless `allow_insecure_http`.
- Commit messages: conventional commits, subject ≤ 72 chars, imperative, lowercase.
- MSRV 1.95, toolchain pinned `1.95.0`.

## Review Focus

1. A replica whose clock is hours behind or a day ahead → its commits are still pulled (per-client journals) and a future clock does not win LWW forever; Task 12 `ignores_future_clock_when_hlc_is_two_days_ahead_of_server`, `pulls_commit_when_writer_clock_lags_by_hours`.
2. Keys with spaces, unicode, `+`, `~`, `/` → SigV4 canonical URI and MemoryS3 must agree with AWS's encoding; test in Task 6 `signs_key_when_it_contains_unicode_and_reserved_chars`.
3. Truncated/hostile XML/JSON/HTTP bodies → error, never panic; tests in Tasks 3, 4, 5 (`*_when_input_is_truncated_at_every_byte`).
4. Two replicas resolving the same conflict at the same time with `KeepBoth` → identical conflict-copy names, no duplicate copies after both sync; Task 13 `converges_when_two_replicas_resolve_same_conflict`.
5. Partially failed upload (chunk PUT ok, journal PUT fails) → retry does not duplicate commits and leaves no orphan visible; Task 12 `commits_once_when_journal_put_fails_then_retries`.

---

## File structure

```
Cargo.toml                       workspace, no external deps
crates/bucketkeep/src/
  lib.rs error.rs secret.rs
  crypto/{mod,sha256,hmac,hkdf,pbkdf2,md5,chacha20poly1305,ct}.rs
  encoding/{mod,hex,base64,percent}.rs
  json.rs xml.rs time.rs rand.rs (SplitMix64, tests + chunker gear table)
  http/{mod,headers,transport,std_transport}.rs
  sigv4.rs
  s3/{mod,config,client,ops_bucket,ops_object,ops_multipart,list,error,retry,presign,raw}.rs
  testing/{mod,memory_s3}.rs     feature "testing" or cfg(test)
  sync/{mod,hlc,ids,path,chunker,blob,record,journal,fold,conflict,replica,snapshot,gc,lease,oplog,state,crypto_envelope,reconcile}.rs
  fs.rs                          std-only local tree scan/apply
crates/bucketkeep/tests/{minio.rs,convergence.rs}
crates/bucketkeep-wasm/src/{lib.rs,abi.rs,api.rs}
crates/bucketkeep-wasm/tests-js/run.mjs
lanekeep/rules/*.rule.ts  lanekeep/fixtures/...  lanekeep/selftest.sh
.github/workflows/{ci,nightly,security,pr-title}.yml
cliff.toml committed.toml lefthook.yml deny.toml typos.toml rustfmt.toml clippy.toml justfile
README.md SECURITY.md CONTRIBUTING.md CHANGELOG.md LICENSE-MIT LICENSE-APACHE AGENTS.md
```

## Tasks

### Task 1: Repository scaffold and guardrails

**Files:** root config files above, `crates/bucketkeep/{Cargo.toml,src/lib.rs,src/error.rs}`, `lanekeep.json`, `lanekeep/rules/{test-naming,test-aaa,no-dependencies,unsafe-needs-safety,no-debug-secrets,actions-pinned}.rule.ts`, `lanekeep/selftest.sh`, fixtures.

**Produces:** `pub enum Error { InvalidInput(String), Parse{what:&'static str, detail:String}, Http{status:u16, ..}, S3(S3Error), Transport(String), Conflict(String), Integrity(String), Crypto(&'static str), NotFound(String), Precondition, Unsupported(String), State(String) }`, `pub type Result<T> = core::result::Result<T, Error>`.

- [ ] Write lanekeep rules with good/bad fixtures; `lanekeep/selftest.sh` passes.
- [ ] `just check` = fmt + clippy -D warnings + test + lanekeep + typos + deny; passes on empty crate.
- [ ] Commit `chore: scaffold workspace and guardrails`.

### Task 2: Crypto primitives

**Files:** `crates/bucketkeep/src/crypto/*.rs`, `secret.rs`.

**Produces:** `sha256(&[u8]) -> [u8;32]`, `Sha256::{new,update,finalize}`, `hmac_sha256(key,&[u8]) -> [u8;32]`, `hkdf_sha256(salt, ikm, info, out:&mut [u8])`, `pbkdf2_hmac_sha256(pw, salt, iters, out)`, `md5(&[u8]) -> [u8;16]`, `chacha20poly1305::{seal(key:&[u8;32], nonce:&[u8;12], aad, pt) -> Vec<u8>, open(..) -> Result<Vec<u8>>}`, `ct_eq(&[u8],&[u8]) -> bool`, `Secret(Vec<u8>)` (zeroize on drop, redacted Debug).

- [ ] Tests with vectors: SHA-256 (`""`, `"abc"`, 448-bit msg, million `a`), HMAC RFC 4231 cases 1–7, HKDF RFC 5869 cases 1–3, PBKDF2-SHA256 (`password`/`salt` 1, 2, 4096 iters), MD5 RFC 1321 suite, ChaCha20-Poly1305 RFC 8439 §2.8.2 + tag-tamper rejection; `Secret` Debug prints `Secret(**redacted**)`.
- [ ] Implement; tests pass; commit `feat(crypto): add std-only primitives`.

### Task 3: Encoding + JSON

**Produces:** `hex::{encode,decode}`, `base64::{encode,decode,encode_url,decode_url}`, `percent::{encode_uri_component(&str, keep_slash: bool) -> String, decode(&str) -> Result<String>}`, `json::{Value{Null,Bool,Number(f64 + i64 lossless int),String,Array,Object(Vec<(String,Value)>)}, parse(&str) -> Result<Value>, Value::to_string()}` with limits depth 128, size caller-checked, duplicate keys rejected; helpers `get`, `as_str`, `as_u64`.
- [ ] Tests: RFC 4648 vectors, SigV4 unreserved set `A-Za-z0-9-_.~`, JSON round trips, escapes incl. surrogate pairs, rejects lone surrogate / trailing comma / depth 129 / duplicate key, never panics on any truncation of a valid document.
- [ ] Commit `feat(encoding): add hex, base64, percent and json`.

### Task 4: XML reader/writer

**Produces:** `xml::{Element{name,attrs,children:Vec<Node>,}, parse(&[u8]) -> Result<Element>, Element::child(name), children_named(name), text() -> String, Writer}`; local names (prefix stripped), DTD/`<!ENTITY` rejected, limits depth 64 / 16 MiB.
- [ ] Tests: ListBucketResult sample, Error sample, entity decoding `&amp;&lt;&gt;&quot;&apos;&#x41;&#65;`, rejects `<!DOCTYPE`, CDATA support, truncation never panics.
- [ ] Commit `feat(xml): add bounded xml reader and writer`.

### Task 5: Time + HTTP model + std transport

**Produces:** `time::{Timestamp(u64 ms), from_civil, to_civil, amz_date() "YYYYMMDDTHHMMSSZ", date_stamp(), iso8601(), parse_iso8601, http_date(), parse_http_date}`, `trait Clock { fn now_ms(&self) -> u64 }`, `SystemClock`, `FixedClock(Cell)`; `http::{Method, Headers (case-insensitive, ordered), HttpRequest{method, url: Url{scheme,host,port,path,query:Vec<(String,String)>}, headers, body: Vec<u8>}, HttpResponse{status, headers, body}, trait Transport { fn send(&mut self, req: &HttpRequest) -> Result<HttpResponse> }}`, `StdTransport::new(StdTransportOptions{timeout, max_body, allow_insecure_http})`, `Url::parse`.
- [ ] Tests: civil conversions for 1970-01-01, 2000-02-29, 2038-01-19, 9999-12-31; HTTP-date round trip; Url parsing incl. IPv6 `[::1]:9000`; StdTransport against an in-test `TcpListener` server: content-length, chunked, rejects non-loopback http without opt-in, respects `max_body`, malformed status line → error.
- [ ] Commit `feat(http): add request model and std transport`.

### Task 6: SigV4

**Produces:** `sigv4::{SigningParams{access_key, secret:&Secret, session_token:Option, region, service:"s3", amz_date}, sign(&mut HttpRequest, &SigningParams, payload: PayloadHash)`, `presign(&HttpRequest, &SigningParams, expires_secs:u32) -> String`, `verify(&HttpRequest, lookup_secret) -> Result<()>` (used by MemoryS3).
- [ ] Tests: AWS SigV4 docs example (GET `/test.txt` range, `examplebucket`, `AKIAIOSFODNN7EXAMPLE`, 20130524) signature `f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41`; presigned example `aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404`; unicode/reserved key encoding; session token header included.
- [ ] Commit `feat(sigv4): sign and presign s3 requests`.

### Task 7: MemoryS3 test server

**Produces:** `testing::MemoryS3` implementing `Transport`: buckets, objects with etag (md5 hex), metadata, ListObjectsV2 (prefix, delimiter, start-after, continuation, max-keys), conditional PUT/GET, Copy, DeleteObjects, multipart, versioning on/off with ListObjectVersions, tagging, SigV4 verification, `Date` header from injected clock, fault injection `fail_next(predicate, FaultKind{Status(u16), Drop})`.
- [ ] Tests drive it with raw signed requests (each feature one test).
- [ ] Commit `test: add in-memory s3 server`.

### Task 8: S3 client — config, errors, retry, object ops

**Produces:** `Config::new(client_id, endpoint, bucket, Credentials) -> Result<Config>`, builders `.region()`, `.path_style(bool)`, `.allow_insecure_http(bool)`, `.prefix()`; `Credentials::new(ak, sk).with_session_token()`; `S3Client<T: Transport>::new(Config, T)`, `.with_clock(Box<dyn Clock>)`, `.with_retry(RetryPolicy)`, `.with_observer(Box<dyn FnMut(&OpEvent)>)`; ops `put_object(PutObject) -> PutObjectOutput{etag, version_id}`, `get_object(GetObject) -> GetObjectOutput{body, etag, metadata, content_range, last_modified}`, `head_object`, `delete_object`, `delete_objects`, `copy_object`, tagging, attributes, acl raw; `S3Error{status, code, message, request_id, resource}`.
- [ ] Tests against MemoryS3 per op; 412 → `Error::Precondition`; 404 → `NotFound`; 503 retried for GET, not retried for non-idempotent POST; Config rejects bad client id / endpoint; `Debug` of Config hides secret.
- [ ] Commit `feat(s3): add client with object operations`.

### Task 9: S3 client — buckets, listing, multipart, presign, raw

**Produces:** `list_objects_v2(ListObjectsV2) -> ListPage{objects, common_prefixes, next}` + `list_all(prefix) -> Iterator`, `list_objects_v1`, `list_object_versions`, bucket ops (create/delete/head/location/versioning/tagging/policy/cors/lifecycle/encryption), multipart (`create`, `upload_part`, `upload_part_copy`, `complete`, `abort`, `list_parts`, `list_multipart_uploads`), `upload(key, &[u8], part_size)` helper choosing single vs multipart and aborting on failure, `presign(method, key, expires)`, `raw(RawRequest) -> HttpResponse`.
- [ ] Tests per op; pagination across 2,500 keys; multipart abort on part failure.
- [ ] Commit `feat(s3): add bucket, listing and multipart operations`.

### Task 10: Sync primitives — HLC, ids, paths, chunker, records

**Produces:** `Hlc{physical_ms,logical}` with `tick(now)`, `observe(other, now)`, `encode() -> String` (13 base36 + 6 base36, lexicographic = order), `decode`; `ClientId::new(&str) -> Result`; `RevId`; `LogicalPath::new(&str) -> Result` (rules from spec, `fold_case()`); `chunker::chunks(&[u8], ChunkParams{min:256KiB, avg:1MiB, max:4MiB}) -> Vec<Range<usize>>` (FastCDC, gear table from SplitMix64 seed 0x6275636b65746b70); `Revision` + `Commit` JSON (de)serialization.
- [ ] Tests: HLC monotonic under backwards clock; encode order matches numeric order (property, 10k pairs); path rejects `..`, `a//b`, `/a`, NUL, 1025-byte; chunker deterministic, boundaries stable after prefix insertion (≥ 80 % chunks shared), respects min/max; record round-trip.
- [ ] Commit `feat(sync): add clocks, ids, paths, chunker and records`.

### Task 11: Fold, heads, conflicts, policies

**Produces:** `fold::State{revisions: BTreeMap<RevId,Revision>, by_path}`, `State::apply(&Commit)`, `heads(path) -> Vec<&Revision>`, `conflicts() -> Vec<Conflict{path, heads}>`, `conflict::{Policy{LastWriterWins, KeepBoth, Manual}, prefer_edit: bool, plan(&Conflict, &Policy) -> Resolution{winner, copies:Vec<(RevId, LogicalPath)>}}`, `conflict_copy_name(path, client, hlc)`.
- [ ] Tests: linear history → 1 head; fork → conflict; merge revision closes it; LWW tie broken by client id; delete-vs-edit with prefer_edit; copy name `a (conflict c2 2026-11-29 10-00-00).txt`, extensionless, dotfile `.env`.
- [ ] Commit `feat(sync): fold journal into heads and plan conflict resolution`.

### Task 12: Replica — journal, blobs, put/get/delete/move/sync/history/restore

**Produces:** `Replica<T: Transport, S: StateStore>::open(S3Client<T>, ReplicaOptions{policy, inline_max:4096, chunk_params, encryption:Option<EncryptionKey>, oplog:bool, mirror:bool}, S) -> Result`, `put(path,&[u8],PutOptions{mtime_ms,mode,meta})`, `put_dir`, `put_symlink`, `get(path) -> Result<Vec<u8>>`, `stat(path) -> Option<Entry>`, `list(prefix) -> Vec<Entry>`, `delete(path)`, `rename(from,to)`, `pull()`, `push()`, `sync() -> SyncReport{pulled, pushed, conflicts_resolved, conflicts_open}`, `history(path) -> Vec<Revision>`, `restore(path,&RevId)`, `conflicts()`, `resolve(path, Resolution)`; `StateStore` trait + `MemoryStateStore` + `FileStateStore`.
- [ ] Tests (two/three replicas on one MemoryS3): put on A visible on B after sync; concurrent edits → conflict under Manual, auto-resolved under LWW; history/restore; rename keeps blobs (no new blob PUT); deleted file reappears via restore; corrupted blob → `Integrity`; missing seq stops cursor and is retried (`retries_gap_when_middle_journal_entry_is_missing`); cloned client id → `ClientIdClash`; Review Focus 1 and 5 tests.
- [ ] Commit `feat(sync): add replica engine`.

### Task 13: Snapshots, compaction, GC, leases, oplog, encryption, mirror

**Produces:** `Replica::compact(CompactOptions{retention})`, `gc(grace_ms)`, `lease::{acquire(name, ttl) -> Lease, renew, release}`, oplog writer (segments `.bucketkeep/logs/<client>/<session>/<seq>.jsonl`, flush on `sync()` and drop), envelope `BK1` seal/open, mirror materialization.
- [ ] Tests: new replica bootstraps from snapshot with journal pruned; GC keeps young unreferenced blobs, deletes old; lease exclusive when conditional writes supported; oplog contains op names, never secret/signature/body (search log bytes for secret); encrypted bucket contains no plaintext path or content bytes; Review Focus 4.
- [ ] Commit `feat(sync): add compaction, gc, leases, oplog and encryption`.

### Task 14: Filesystem reconcile

**Produces:** `reconcile::{LocalEntry{path, kind, size, mtime_ms, mode, content_hash:Option}, plan(&[LocalEntry], &BaseIndex, &State) -> SyncPlan{uploads, downloads, local_deletes, remote_deletes, conflicts, case_collisions}}`, `fs::{scan(root) -> Vec<LocalEntry>, apply(root, &SyncPlan, &mut Replica)}` (std only, atomic write via temp+rename, never follows symlinks out of root).
- [ ] Tests: three-way cases (local only change, remote only, both, delete/edit both ways, dir↔file), case collision `A.txt` vs `a.txt`, scan/apply round trip in temp dir, symlink escape refused.
- [ ] Commit `feat(fs): reconcile local trees with the replica`.

### Task 15: WASM crate

**Produces:** exports `bk_alloc`, `bk_free`, `bk_call`, `bk_version`; imports `bucketkeep_host.http_send`, `bucketkeep_host.now_ms`; ops `version`, `s3.prepare`, `s3.parse`, `replica.open`, `replica.put|get|delete|rename|list|stat|sync|history|restore|conflicts|resolve|export_state|close`.
- [ ] Rust tests of `api.rs` (JSON in/out) with a fake host; `cargo build --target wasm32-unknown-unknown --release`; Node harness `tests-js/run.mjs` loads the `.wasm`, implements `http_send` with a tiny in-JS S3 stub, asserts put/get/sync round trip and `s3.prepare` signature.
- [ ] Commit `feat(wasm): expose the engine over a json abi`.

### Task 16: CI/CD, release, docs, publish

- [ ] `ci.yml` (fmt, clippy, test on linux/mac/windows, wasm build + node test, lanekeep, typos, MinIO integration, MSRV), `security.yml` (deny, audit, scorecard), `pr-title.yml`, `nightly.yml` (gate → version via git-cliff → bump → changelog → tag → GitHub release with `.wasm`, `.crate`, checksums, provenance).
- [ ] README (quick start, HTTPS transport adapter snippet, WASM host guide), SECURITY.md, CONTRIBUTING.md, AGENTS.md, licenses.
- [ ] `gh repo create fmsouza/bucketkeep --public`, push, verify CI green.
