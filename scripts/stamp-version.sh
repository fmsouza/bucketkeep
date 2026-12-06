#!/usr/bin/env bash
# Stamp release VERSION (x.y.z) into Cargo.toml, Cargo.lock and the README's install snippets.
# The nightly workflow runs it before building; run it by hand for a `chore(release): vVERSION`
# pull request when main does not take the workflow's own commit.
set -euo pipefail
VERSION=${1:?usage: scripts/stamp-version.sh x.y.z}
[[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "not a version: $VERSION" >&2; exit 1; }
cargo fetch --locked
perl -pi -e "s/^version = \"[^\"]*\"/version = \"$VERSION\"/; s/^bucketkeep = \{ version = \"[^\"]*\"/bucketkeep = { version = \"$VERSION\"/" Cargo.toml
cargo update --workspace --offline
grep -q "^version = \"$VERSION\"" Cargo.toml
# The README's install snippets pin the git tag; point them at the release being cut.
perl -pi -e "s#(github\.com/fmsouza/bucketkeep\", tag = \")v[0-9]+\.[0-9]+\.[0-9]+\"#\${1}v$VERSION\"#g" README.md
if grep -E 'github\.com/fmsouza/bucketkeep", tag = "v' README.md | grep -vq "tag = \"v$VERSION\""; then
  echo "README.md still pins an install tag other than v$VERSION" >&2; exit 1
fi
grep -q "tag = \"v$VERSION\"" README.md || { echo "README.md has no install tag to stamp" >&2; exit 1; }
