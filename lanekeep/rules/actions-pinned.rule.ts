// lanekeep/rules/actions-pinned.rule.ts
import { defineRule } from 'lanekeep';

const USES_RE = /^\s*-?\s*uses:\s*["']?([^"'\s#]+)/;
const PINNED_RE = /^[\w.-]+\/[\w./-]+@[0-9a-f]{40}$/;

export default defineRule({
  id: 'bucketkeep/actions-pinned',
  language: ['yaml'],
  severity: 'error',
  card: {
    message: 'GitHub Actions are pinned to a full commit SHA, with the tag in a comment',
    remediation:
      'Replace the tag with the 40-character commit SHA it points at and keep the tag as a trailing comment: `uses: actions/checkout@<sha> # v5.0.0`. Tags are mutable; a moved tag runs someone else\'s code with this repository\'s token. Local actions (`./…`) are exempt.',
    examples: {
      bad: '- uses: actions/checkout@v5',
      good: '- uses: actions/checkout@08c6903cd8c0fde910a37f88322edcfb5dd907a8 # v5.0.0',
    },
  },
  gates: { pathMatches: ['.github/**/*.yml', '.github/**/*.yaml', 'cases/**/*.yml'] },
  query: `(stream) @root`,
  check(ctx, m) {
    if (m.root === undefined) return;
    const lines = (ctx.text(m.root) ?? '').split('\n');
    lines.forEach((line, i) => {
      const mm = USES_RE.exec(line);
      if (mm === null) return;
      const target = mm[1];
      if (target.startsWith('./') || target.startsWith('docker://')) return;
      if (!PINNED_RE.test(target)) {
        ctx.report(m.root, { message: `line ${i + 1}: \`${target}\` is not pinned to a commit SHA` });
      }
    });
  },
});
