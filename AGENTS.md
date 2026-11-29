# bucketkeep — agent guide

A Rust library (and WASM module) that turns any S3-compatible bucket into
revisioned, conflict-aware backup and sync storage.
Spec: `docs/superpowers/specs/2026-11-29-bucketkeep-design.md`. Architecture: `docs/architecture.md`.

## Where does my code go?

| I am adding… | Path |
|---|---|
| A crypto, encoding, JSON or XML primitive | `crates/bucketkeep/src/{crypto,encoding}/`, `json.rs`, `xml.rs` |
| HTTP model, URL, std transport | `crates/bucketkeep/src/http/` |
| Signing | `crates/bucketkeep/src/sigv4.rs` |
| An S3 operation | `crates/bucketkeep/src/s3/` (`object.rs`, `bucket.rs`, `list.rs`, `multipart.rs`) |
| S3 protocol served from other storage (listings, conditional writes, multipart) | `crates/bucketkeep/src/adapter/server.rs` (`S3Adapter`); storage itself behind `ObjectBackend` in `adapter/backend.rs`, the folder one in `adapter/dir.rs` |
| Sync engine behaviour | `crates/bucketkeep/src/sync/` (`replica.rs`, `fold.rs`, `conflict.rs`, `maintenance.rs`, …) |
| Local filesystem behaviour | `crates/bucketkeep/src/fs.rs` (the only module allowed `std::fs` besides `sync/state.rs` and the folder backend `adapter/dir.rs`) |
| A WASM op | `crates/bucketkeep-wasm/src/api.rs` (safe); `abi.rs` only for the raw exports |
| An in-memory S3 behaviour for tests | `crates/bucketkeep/src/testing/mem_backend.rs` (the protocol itself is `adapter/server.rs`) |
| A real-server check | `crates/bucketkeep/tests/s3_compat.rs` |

## Golden rules (enforced by clippy, lanekeep or a test)

1. **TDD, red → green.** Write the failing test, run it, watch it fail, then implement.
2. **Test shape.** `outcome_when_condition` names; `// Arrange`, `// Act`, `// Assert` sections.
   Helpers that unwrap live in `*_test.rs` files included with `#[path]`.
3. **Reviewed dependencies.** External crates are declared once in the root
   `[workspace.dependencies]` and must be on the list in `lanekeep/rules/approved-dependencies.rule.ts`;
   members use `workspace = true`.
4. **`unsafe` only in `crates/bucketkeep-wasm/src/abi.rs`**, each block under a one-line
   `// SAFETY:` comment.
5. **No panics.** No `unwrap`/`expect`/`panic!`/`todo!`/`dbg!`/`println!` outside tests.
6. **Secrets are `bucketkeep::Secret`.** Fields named like keys, tokens or passwords must be.
7. **Time from a `Clock`, sleep through a `Sleeper`.** `SystemTime::now`, `thread::sleep` and
   `process::*` are restricted.
8. **WASM builds.** `cargo build -p bucketkeep --target wasm32-unknown-unknown` must pass.
9. **Pinned actions.** Every `uses:` is a 40-character SHA with the tag in a comment.
10. **Conventional commits.** Releases and changelogs are computed from them.

## Commands

```bash
just check                         # everything CI runs
cargo test --workspace             # unit tests
just wasm                          # build the module and run the Node harness
lanekeep check --format agent      # architecture rules
```
