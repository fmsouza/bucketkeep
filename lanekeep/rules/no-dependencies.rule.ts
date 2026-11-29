// lanekeep/rules/no-dependencies.rule.ts
import { defineRule } from 'lanekeep';

/** Tables that declare dependencies: [dependencies], [dev-dependencies], [build-dependencies],
 * [workspace.dependencies] and their [target.'cfg(..)'.*] forms. */
const DEP_TABLE_RE = /^\[\s*(?:workspace\.|target\.[^\]]+\.)?(?:dev-|build-)?dependencies(?:\.[^\]]+)?\s*\]/;
/** A dependency line that only points inside the workspace. */
const LOCAL_RE = /\b(?:path\s*=|workspace\s*=\s*true)/;

export default defineRule({
  id: 'bucketkeep/no-dependencies',
  language: ['toml'],
  severity: 'error',
  card: {
    message: 'bucketkeep has zero external dependencies: std, core and alloc only',
    remediation:
      'Remove the crates.io/git dependency and implement what you need in-tree (see docs/architecture.md). Only workspace-internal `path = "…"` or `workspace = true` entries are allowed in any dependencies table.',
    examples: {
      bad: '[dependencies]\nserde = "1"',
      good: '[dependencies]\nbucketkeep = { path = "../bucketkeep" }',
    },
  },
  gates: { pathMatches: ['**/Cargo.toml', 'cases/**/*.toml'] },
  query: `(document) @root`,
  check(ctx, m) {
    if (m.root === undefined) return;
    const lines = (ctx.text(m.root) ?? '').split('\n');
    let inDeps = false;
    let header = '';
    lines.forEach((raw, i) => {
      const line = raw.trim();
      if (line.startsWith('[')) {
        inDeps = DEP_TABLE_RE.test(line);
        header = line;
        // [dependencies.foo] form: the table itself is the dependency.
        if (inDeps && /dependencies\.[^\]]+\]/.test(line)) {
          const body = lines.slice(i + 1).join('\n').split(/\n\s*\[/)[0];
          if (!LOCAL_RE.test(body)) {
            ctx.report(m.root, { message: `line ${i + 1}: ${line} is an external dependency` });
          }
          inDeps = false;
        }
        return;
      }
      if (!inDeps || line === '' || line.startsWith('#')) return;
      if (!LOCAL_RE.test(line)) {
        ctx.report(m.root, { message: `line ${i + 1}: \`${line}\` in ${header} is an external dependency` });
      }
    });
  },
});
