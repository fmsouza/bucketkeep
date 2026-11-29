// lanekeep/rules/test-aaa.rule.ts
import { defineRule } from 'lanekeep';
import type { Node } from 'lanekeep';

import { fnName, hasAttribute } from './lib/rust.ts';

const TEST_ATTR_RE = /^#\[(?:\w+::)*test\s*(?:\(|\])/;
const MARKER_TRY_RE = /^\/\/\s*(Arrange|Act|Assert|Assign)\b/;
const MARKER_RE =
  /^\/\/ ((?:Arrange|Act|Assert)(?: \/ (?:Arrange|Act|Assert))*)((?:\s+[—–-]{1,2}\s|:\s|\s\().*)?$/;

export default defineRule({
  id: 'bucketkeep/test-aaa',
  language: ['rust'],
  severity: 'error',
  card: {
    message:
      'Every Rust test body is sectioned // Arrange, optional // Act, // Assert — in that order',
    remediation:
      'Start the #[test] fn body with "// Arrange", put "// Act" before the call under test (omit it when there is none) and "// Assert" before the assertions. Sections that share code combine as "// Arrange / Act" or "// Arrange / Act / Assert". A later Act/Assert pair may follow. "// Assign" is not a section name. Known limit: it checks presence and order, not which line carries // Act; putting // Act on the call under test is a review-only check.',
    examples: {
      bad: '#[test] fn x_when_y() { let r = run(); assert!(r.is_ok()); }',
      good: '#[test] fn x_when_y() {\n    // Arrange / Act\n    let r = run();\n    // Assert\n    assert!(r.is_ok());\n}',
    },
  },
  gates: { pathMatches: ['**/*.rs'], fileContains: ['test'] },
  query: `(function_item body: (block) @body) @fn`,
  check(ctx, m) {
    const fn = m.fn;
    const body = m.body;
    if (fn === undefined || body === undefined || !hasAttribute(ctx, fn, TEST_ATTR_RE)) return;
    const name = fnName(ctx, fn) ?? '?';
    const markers: Array<{ node: Node; words: string[] }> = [];
    const contentAfter: number[] = [];
    let before = 0;
    for (const child of ctx.namedChildren(body)) {
      const k = ctx.kind(child);
      if (k === 'line_comment' || k === 'block_comment') {
        const raw = (ctx.text(child) ?? '').trimEnd();
        if (!MARKER_TRY_RE.test(raw)) continue;
        const mm = MARKER_RE.exec(raw);
        if (mm === null) {
          ctx.report(child, {
            message: `malformed section marker "${raw}" in ${name} — write "// Arrange", "// Act", "// Assert" or a combined "// Arrange / Act"`,
          });
          return;
        }
        markers.push({ node: child, words: mm[1].split(' / ') });
        contentAfter.push(0);
        continue;
      }
      if (markers.length === 0) before += 1;
      else contentAfter[contentAfter.length - 1] += 1;
    }
    if (markers.length === 0) {
      ctx.report(fn, { message: `test ${name} has no // Arrange … // Assert sections` });
      return;
    }
    const words = markers.flatMap((mk) => mk.words);
    if (words[0] !== 'Arrange')
      ctx.report(markers[0].node, { message: `the first section of ${name} must be // Arrange` });
    else if (words.indexOf('Arrange', 1) !== -1)
      ctx.report(markers[0].node, { message: `// Arrange appears more than once in ${name}` });
    if (words[words.length - 1] !== 'Assert')
      ctx.report(markers[markers.length - 1].node, {
        message: `the last section of ${name} must be // Assert`,
      });
    if (before > 0)
      ctx.report(markers[0].node, {
        message: `statements above the first section marker in ${name}`,
      });
    markers.forEach((mk, i) => {
      if (contentAfter[i] === 0)
        ctx.report(mk.node, { message: `empty section "${ctx.text(mk.node) ?? ''}" in ${name}` });
    });
  },
});
