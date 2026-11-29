// lanekeep/rules/unsafe-confined.rule.ts
import { defineRule } from 'lanekeep';
import type { Node, RuleContext } from 'lanekeep';

export interface UnsafeConfinedOptions {
  /** The only files where `unsafe` may appear. */
  allow?: string[];
}

function globToRe(glob: string): RegExp {
  const esc = glob.replace(/[.+^${}()|[\]\\]/g, '\\$&').replace(/\*\*/g, '\u0000').replace(/\*/g, '[^/]*');
  return new RegExp('^' + esc.replace(/\u0000/g, '.*') + '$');
}

function previousComment(ctx: RuleContext, node: Node): string {
  // Walk up to the statement that holds the unsafe block, then look at the sibling before it.
  let cur: Node | undefined = node;
  for (let depth = 0; cur !== undefined && depth < 4; depth += 1) {
    const parent = ctx.parent(cur);
    if (parent === undefined) break;
    const sibs = ctx.namedChildren(parent);
    const idx = sibs.indexOf(cur);
    if (idx > 0) {
      const prev = sibs[idx - 1];
      const k = ctx.kind(prev);
      if (k === 'line_comment' || k === 'block_comment') return ctx.text(prev) ?? '';
    }
    cur = parent;
  }
  return '';
}

export default (options: UnsafeConfinedOptions = {}) => {
  const allow = (options.allow ?? []).map(globToRe);
  return defineRule({
    id: 'bucketkeep/unsafe-confined',
    language: ['rust'],
    severity: 'error',
    card: {
      message: '`unsafe` lives only in the WASM ABI shim, and every block says why it is sound',
      remediation:
        'Move the code into crates/bucketkeep-wasm/src/abi.rs (the only file allowed to use `unsafe`) and put a `// SAFETY: …` comment directly above each unsafe block explaining the invariant that makes it sound. The core crate is #![forbid(unsafe_code)].',
      examples: {
        bad: 'fn f(p: *const u8) -> u8 { unsafe { *p } }',
        good: 'fn f(p: *const u8) -> u8 {\n    // SAFETY: p comes from bk_alloc and is in bounds.\n    unsafe { *p }\n}',
      },
    },
    gates: { pathMatches: ['**/*.rs'], fileContains: ['unsafe'] },
    query: `[(unsafe_block) @u (function_item (function_modifiers) @mods) (impl_item "unsafe" @u)]`,
    check(ctx, m) {
      const node = m.u ?? m.mods;
      if (node === undefined) return;
      if (m.mods !== undefined && !/\bunsafe\b/.test(ctx.text(m.mods) ?? '')) return;
      if (!allow.some((re) => re.test(ctx.filePath))) {
        ctx.report(node, { message: `\`unsafe\` outside the allowed files (${ctx.filePath})` });
        return;
      }
      if (m.u !== undefined && ctx.kind(m.u) === 'unsafe_block' && !/SAFETY:/.test(previousComment(ctx, m.u))) {
        ctx.report(m.u, { message: 'unsafe block without a `// SAFETY:` comment directly above it' });
      }
    },
  });
};
