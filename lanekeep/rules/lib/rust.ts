// Rust syntax helpers shared by the bucketkeep rules (adapted from portavia).
import type { Node, RuleContext } from 'lanekeep';

/** Text of each attribute_item immediately preceding `item` (comments skipped), nearest last. */
export function precedingAttributes(ctx: RuleContext, item: Node): string[] {
  const parent = ctx.parent(item);
  if (parent === undefined) return [];
  const sibs = ctx.namedChildren(parent);
  const idx = sibs.indexOf(item);
  const out: string[] = [];
  for (let i = idx - 1; i >= 0; i -= 1) {
    const k = ctx.kind(sibs[i]);
    if (k === 'line_comment' || k === 'block_comment') continue;
    if (k !== 'attribute_item') break;
    out.unshift(ctx.text(sibs[i]) ?? '');
  }
  return out;
}
export const hasAttribute = (ctx: RuleContext, item: Node, re: RegExp): boolean =>
  precedingAttributes(ctx, item).some((a) => re.test(a));
export function fnName(ctx: RuleContext, fn: Node): string | undefined {
  const id = ctx.namedChildren(fn).find((c) => ctx.kind(c) === 'identifier');
  return id === undefined ? undefined : ctx.text(id);
}
/** true in `*_test.rs`, `tests.rs`, `testing.rs`, `tests/**`, `benches/**`, `examples/**`, inside a `#[cfg(test)]` mod or a `#[test]`/`#[tokio::test]` fn. */
export function isRustTestContext(ctx: RuleContext, node: Node): boolean {
  if (/_test\.rs$|(^|\/)(tests|testing)\.rs$|(^|\/)(tests|benches|examples)\//.test(ctx.filePath)) return true;
  for (const a of [node, ...ctx.ancestors(node)]) {
    const k = ctx.kind(a);
    if (k === 'mod_item' && hasAttribute(ctx, a, /cfg\(\s*test\s*\)/)) return true;
    if (k === 'function_item' && hasAttribute(ctx, a, /#\[(tokio::)?test\b/)) return true;
  }
  return false;
}
