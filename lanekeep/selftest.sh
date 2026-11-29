#!/usr/bin/env bash
# Self-test for the project's lanekeep rules: every cases/bad/<rule>.* must trip bucketkeep/<rule>,
# and no cases/good/* file may trip anything.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
fixtures="$here/fixtures"
rm -rf "$fixtures/.lk-rules" && cp -R "$here/rules" "$fixtures/.lk-rules"
trap 'rm -rf "$fixtures/.lk-rules" "$fixtures/.lanekeep"' EXIT
out="$(cd "$fixtures" && lanekeep check --format json --no-cache 2>/dev/null || true)"
python3 - "$fixtures" <<PY "$out"
import json, os, sys
fixtures = sys.argv[1]
report = json.loads(sys.argv[2])
failed = False
by_file, messages = {}, {}
for v in report.get("violations", []):
    rel = v["location"]["file"]
    by_file.setdefault(rel, set()).add(v["rule_id"])
    messages.setdefault((rel, v["rule_id"]), []).append(v["message"])
# A case is a file or a folder named <rule>[.<case>]; a bad case may name the message it must
# produce in a sibling <case>.expect file.
for kind in ("bad", "good"):
    root = os.path.join(fixtures, "cases", kind)
    for name in sorted(os.listdir(root)):
        if name.endswith(".expect"):
            continue
        path = os.path.join(root, name)
        rule = "bucketkeep/" + name.split(".", 1)[0]
        files = [path] if os.path.isfile(path) else [os.path.join(d, f) for d, _, fs in os.walk(path) for f in fs]
        rels = [os.path.relpath(f, fixtures) for f in files]
        hits = set().union(*(by_file.get(r, set()) for r in rels))
        said = [m for r in rels for m in messages.get((r, rule), [])]
        expect_path = path + ".expect"
        expected = open(expect_path).read().strip() if os.path.exists(expect_path) else None
        label = f"cases/{kind}/{name}"
        if kind == "bad" and rule not in hits:
            print(f"FAIL {label}: expected {rule}, got {sorted(hits) or 'nothing'}"); failed = True
        elif kind == "bad" and expected and not any(expected in m for m in said):
            print(f"FAIL {label}: expected a message with {expected!r}, got {said}"); failed = True
        elif kind == "good" and hits:
            print(f"FAIL {label}: expected clean, got {sorted(hits)}"); failed = True
        else:
            print(f"ok   {label}")
sys.exit(1 if failed else 0)
PY
