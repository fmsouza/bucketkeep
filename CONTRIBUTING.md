# Contributing

## Setup

- Rust is pinned by `rust-toolchain.toml` (1.95.0, with `wasm32-unknown-unknown`).
- Tools: [just](https://just.systems), [lefthook](https://lefthook.dev),
  [lanekeep](https://github.com/fmsouza/lanekeep), [typos](https://github.com/crate-ci/typos),
  [committed](https://github.com/crate-ci/committed),
  [cargo-deny](https://github.com/EmbarkStudios/cargo-deny), Node 20+ (WASM harness),
  [git-cliff](https://git-cliff.org) (release notes), Docker (S3-compatibility tests).
- `just setup` installs the git hooks; `just check` runs everything CI runs.

## How we work

1. **Test first.** Write the failing test, watch it fail for the right reason, then make it
   pass. Every behaviour has a test.
2. **Test shape.** Names read `outcome_when_condition` (`rejects_key_when_bucket_is_not_encrypted`),
   bodies are sectioned `// Arrange`, `// Act`, `// Assert`. Test-only helpers live in files named
   `*_test.rs`.
3. **Reviewed dependencies only.** Declare external crates once, in the root
   `[workspace.dependencies]`, and add them to the reviewed list in
   `lanekeep/rules/approved-dependencies.rule.ts`. Prefer a maintained, widely used crate over
   an in-tree reimplementation of a standard primitive.
4. **No panics.** No `unwrap`, `expect`, `panic!` or `println!` outside tests; return
   `bucketkeep::Error`.
5. **Secrets are `Secret`.** Any field that holds a key, token or password.
6. **Portability.** The core builds for `wasm32-unknown-unknown`; `std::fs`, sockets, threads
   and the system clock live only behind `#[cfg(not(target_arch = "wasm32"))]` in their own
   modules. Time comes from a `Clock`.

## S3-compatibility tests

```bash
docker run -d --name s3 -p 127.0.0.1:7070:7070 -e ROOT_ACCESS_KEY=bkadmin -e ROOT_SECRET_KEY=bksecret123 versity/versitygw posix /tmp
BUCKETKEEP_S3_ENDPOINT=http://127.0.0.1:7070 BUCKETKEEP_S3_ACCESS_KEY=bkadmin BUCKETKEEP_S3_SECRET_KEY=bksecret123 \
  cargo test -p bucketkeep --test s3_compat -- --test-threads=1
```

## Commits and releases

Commits and PR titles are [Conventional Commits](https://www.conventionalcommits.org)
(`feat(sync): …`, `fix(s3): …`), checked by `committed`. PRs are squash-merged, so the title
becomes the commit. Every night, if `main` has a `feat`, `fix`, `perf`, `revert` or breaking
commit since the last tag and CI passed on it, the `nightly` workflow picks the next SemVer
version with git-cliff, writes the changelog, fast-forwards main with a `chore(release)` commit
that stamps the version into `Cargo.toml`, tags that commit, and publishes the release.

`main` takes changes only through pull requests, which can refuse the workflow's own commit. Then
the run fails and says so: open a pull request titled `chore(release): vX.Y.Z` with the stamp
(`just stamp X.Y.Z`, the version `just next-version` gives), merge it once CI passes, and run the
`nightly` workflow again. Finding `main` already stamped, it tags that commit as it is.
