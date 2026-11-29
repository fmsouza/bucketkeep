# Security

## Reporting a vulnerability

Please report privately through
[GitHub's private vulnerability reporting](https://github.com/fmsouza/bucketkeep/security/advisories/new).
Do not open a public issue. You will get an answer within a week; fixes ship in the next nightly
release, with an advisory once users can upgrade.

## What bucketkeep protects, and how

| Asset | Protection |
|---|---|
| S3 credentials | Held in `Secret`: redacted in `Debug` and `Display`, compared in constant time, wiped on drop. Never written to errors, the operation log or the WASM answers. Signed requests carry signatures, never secrets. |
| Traffic | `StdTransport` speaks HTTPS through `rustls` with the Mozilla root certificates, follows no redirects, and refuses plain HTTP to anything but loopback unless `allow_insecure_http` is set. bucketkeep never implements its own TLS. |
| Content at rest | Optional client-side encryption: ChaCha20-Poly1305 with keys derived by HKDF-SHA256 from a 32-byte key or PBKDF2-HMAC-SHA256 (600 000 iterations) from a passphrase. Every object is bound to its key (AAD); nonces are derived from the object key and a keyed hash of the plaintext, so a nonce never repeats for different plaintext. Blob names are keyed HMACs, so the bucket cannot be probed for known content. A wrong or missing key is refused at open. |
| Integrity | Every chunk is checked against its content id and every file against its size and hash on read. Journal entries that fail to parse are treated as gaps and retried, never applied. |
| Concurrency | Per-client journals (no shared object is overwritten by two writers), idempotent retries through an outbox, conditional writes (`If-None-Match`/`If-Match`) when the store supports them, a client-id clash check, and advisory leases for maintenance. |
| Local files | `fs` never follows symlinks while scanning, never writes through a symlinked directory, refuses to create links that point out of the tree, and writes downloads to a temporary file that is renamed into place. |
| Hostile input | XML, JSON, HTTP and envelope parsing is bounded (sizes, depth, header sizes) and returns errors instead of panicking: `quick-xml` with DTDs refused and only predefined entities, `serde_json` with duplicate keys refused, `ureq` with a response-header cap and a body limit. The XML, JSON and envelope parsers are tested against input cut at every byte. Production code may not `unwrap`, `expect` or `panic!` (clippy-enforced). |

Without encryption, anyone who can read the bucket can read your paths, content and the
operation log. Without conditional-write support in the store, two replicas sharing a client id
can race; give every device its own client id.

## Supply chain

- Third-party crates only from a reviewed list (RustCrypto, `aws-sigv4`, `serde_json`,
  `quick-xml`, `ureq`/`rustls`), declared once in the workspace and enforced by lanekeep;
  `cargo deny` checks the full graph for advisories, licenses and sources, and Dependabot
  proposes updates.
- `#![forbid(unsafe_code)]` in the core crate; `unsafe` exists only in
  `crates/bucketkeep-wasm/src/abi.rs`, each block with a `// SAFETY:` justification.
- Every GitHub Action is pinned to a full commit SHA; container images by digest.
- Releases are built by the nightly workflow only from commits whose CI passed, with signed SLSA
  build provenance: `gh attestation verify <asset> -R fmsouza/bucketkeep`.
- Daily advisory checks and an OpenSSF Scorecard run.
