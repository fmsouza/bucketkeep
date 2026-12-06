# bucketkeep developer tasks. `just check` is the gate CI runs.

set shell := ["bash", "-euo", "pipefail", "-c"]

default: check

# Install git hooks.
setup:
    lefthook install

fmt:
    cargo fmt --all

# Everything CI checks, in the order a failure is cheapest to find.
check: fmt-check lint test wasm lanekeep typos deny

fmt-check:
    cargo fmt --all -- --check

lint:
    cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
    cargo clippy -p bucketkeep --no-default-features --all-targets --locked -- -D warnings
    cargo clippy -p bucketkeep-wasm --target wasm32-unknown-unknown --locked -- -D warnings

test:
    cargo test --workspace --all-features --locked
    cargo test -p bucketkeep --no-default-features --locked
    out=$(cargo tree -p bucketkeep --no-default-features -e normal --prefix none --locked); ! grep -E '^(ureq|rustls|ring) ' <<<"$out"

# Build the WASM module and run the Node harness against it.
wasm:
    cargo build -p bucketkeep-wasm --target wasm32-unknown-unknown --profile wasm --locked
    node crates/bucketkeep-wasm/tests-js/run.mjs target/wasm32-unknown-unknown/wasm/bucketkeep_wasm.wasm

lanekeep:
    lanekeep check --format agent
    ./lanekeep/selftest.sh

typos:
    typos

deny:
    cargo deny check

# Integration tests against a real MinIO (docker), over plain HTTP on loopback.
minio:
    docker run -d --rm --name bucketkeep-minio -p 9000:9000 -e MINIO_ROOT_USER=bucketkeep -e MINIO_ROOT_PASSWORD=bucketkeep-secret minio/minio server /data
    until curl -sf http://127.0.0.1:9000/minio/health/live; do sleep 1; done
    BUCKETKEEP_MINIO_URL=http://127.0.0.1:9000 cargo test -p bucketkeep --all-features --test minio -- --nocapture; status=$?; docker stop bucketkeep-minio; exit $status

# The version the next release will get, from conventional commits since the last tag.
next-version:
    git cliff --bumped-version

changelog:
    git cliff --unreleased

# Stamp release VERSION into Cargo.toml, Cargo.lock and the README (for a chore(release) PR).
stamp VERSION:
    scripts/stamp-version.sh {{VERSION}}

# The S3-compatibility tests against a throwaway VersityGW container.
s3-compat:
    docker rm -f bucketkeep-s3 >/dev/null 2>&1 || true
    docker run -d --name bucketkeep-s3 -p 127.0.0.1:7070:7070 -e ROOT_ACCESS_KEY=bkadmin -e ROOT_SECRET_KEY=bksecret123 versity/versitygw posix /tmp
    BUCKETKEEP_S3_ENDPOINT=http://127.0.0.1:7070 BUCKETKEEP_S3_ACCESS_KEY=bkadmin BUCKETKEEP_S3_SECRET_KEY=bksecret123 cargo test -p bucketkeep --test s3_compat -- --test-threads=1; status=$?; docker rm -f bucketkeep-s3 >/dev/null; exit $status
