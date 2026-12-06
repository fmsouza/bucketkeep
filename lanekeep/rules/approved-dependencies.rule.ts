// lanekeep/rules/approved-dependencies.rule.ts
import { defineRule } from 'lanekeep';

/** The reviewed external crates. Adding one is a security decision: say why in the PR, check its
 * maintenance, license (deny.toml) and WASM build, then list it here. */
const APPROVED = new Set([
  // Crypto: RustCrypto, pure Rust, WASM-friendly.
  'sha2', 'hmac', 'hkdf', 'pbkdf2', 'md-5', 'chacha20poly1305',
  // Formats.
  'serde', 'serde_json', 'quick-xml',
  // Compression: pure Rust DEFLATE/zlib (rust-lang/flate2's backend), no unsafe, WASM-friendly.
  'miniz_oxide',
  // Request signing (the AWS SDK's own SigV4 implementation).
  'aws-sigv4', 'aws-credential-types', 'aws-smithy-runtime-api',
  // Native HTTP/1.1 with TLS (not built for WASM).
  'ureq',
]);

/** Tables that declare dependencies: [dependencies], [dev-dependencies], [build-dependencies],
 * [workspace.dependencies] and their [target.'cfg(..)'.*] forms. */
const DEP_TABLE_RE = /^\[\s*(?:workspace\.|target\.[^\]]+\.)?(?:dev-|build-)?dependencies(?:\.[^\]]+)?\s*\]/;
const WORKSPACE_TABLE_RE = /^\[\s*workspace\.dependencies(?:\.([^\]\s]+))?\s*\]/;
/** A dependency line that only points inside the workspace or at the central declaration. */
const LOCAL_RE = /\b(?:path\s*=|workspace\s*=\s*true)/;
const NAME_RE = /^"?([A-Za-z0-9_-]+)"?\s*=/;

export default defineRule({
  id: 'bucketkeep/approved-dependencies',
  language: ['toml'],
  severity: 'error',
  card: {
    message: 'external crates are declared once, in the root [workspace.dependencies], and only from the approved list',
    remediation:
      'Member crates use `name = { workspace = true }`. A new external crate needs a review (maintenance, license, WASM build) and an entry in APPROVED in lanekeep/rules/approved-dependencies.rule.ts.',
    examples: {
      bad: '[dependencies]\nsha2 = "0.11"',
      good: '[workspace.dependencies]\nsha2 = "0.11"\n\n# crates/x/Cargo.toml\n[dependencies]\nsha2 = { workspace = true }',
    },
  },
  gates: { pathMatches: ['**/Cargo.toml', 'cases/**/*.toml'] },
  query: `(document) @root`,
  check(ctx, m) {
    if (m.root === undefined) return;
    const lines = (ctx.text(m.root) ?? '').split('\n');
    const approve = (name: string, i: number) => {
      if (!APPROVED.has(name)) {
        ctx.report(m.root!, {
          message: `line ${i + 1}: \`${name}\` is not on the approved dependency list`,
        });
      }
    };
    let inDeps = false;
    let central = false;
    let header = '';
    lines.forEach((raw, i) => {
      const line = raw.trim();
      if (line.startsWith('[')) {
        inDeps = DEP_TABLE_RE.test(line);
        const ws = WORKSPACE_TABLE_RE.exec(line);
        central = ws !== null;
        header = line;
        // [*dependencies.foo] form: the table itself is the dependency.
        const named = /dependencies\.([^\]\s]+)\s*\]/.exec(line);
        if (inDeps && named) {
          const body = lines.slice(i + 1).join('\n').split(/\n\s*\[/)[0];
          if (central) {
            if (!LOCAL_RE.test(body)) approve(named[1].replace(/"/g, ''), i);
          } else if (!LOCAL_RE.test(body)) {
            ctx.report(m.root!, {
              message: `line ${i + 1}: ${line} must use \`workspace = true\` (declare it in [workspace.dependencies])`,
            });
          }
          inDeps = false;
        }
        return;
      }
      if (!inDeps || line === '' || line.startsWith('#')) return;
      if (LOCAL_RE.test(line)) return;
      const name = NAME_RE.exec(line)?.[1] ?? line;
      if (central) {
        approve(name, i);
      } else {
        ctx.report(m.root!, {
          message: `line ${i + 1}: \`${name}\` in ${header} must use \`workspace = true\` (declare it in [workspace.dependencies])`,
        });
      }
    });
  },
});
