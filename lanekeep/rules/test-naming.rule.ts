// lanekeep/rules/test-naming.rule.ts
import { defineRule } from 'lanekeep';

import { fnName, hasAttribute } from './lib/rust.ts';

/** `#[test]`, `#[tokio::test]`, `#[tokio::test(flavor = "…")]` — any attribute path ending in `test`. */
export const TEST_ATTR_RE = /^#\[(?:\w+::)*test\s*(?:\(|\])/;
const NAME_RE = /^[a-z0-9]+(?:_[a-z0-9]+)*_when_[a-z0-9]+(?:_[a-z0-9]+)*$/;
export const MAX_NAME_LENGTH = 90;

/** Conditions that say nothing: the call happened, not the situation. A stem plus a concrete qualifier is fine. */
export const DEFAULT_BANNED_CONDITION_STEMS = [
  'queried',
  'checked',
  'accessed',
  'constructed',
  'built',
  'created',
  'inspected',
  'measured',
  'formatted',
  'compared',
  'called',
  'invoked',
  'used',
  'tested',
  'executed',
  'run',
  'runs',
  'printed',
  'read_as_a_constant',
  'fresh_instance',
  'converted_to_a_string',
  'debug_printed',
  'default_constructed',
];

export interface RustTestNamingOptions {
  /** Replaces the default list of bare vague `_when_` conditions. Matched against the whole condition. */
  bannedConditionStems?: string[];
}

export default (options: RustTestNamingOptions = {}) => {
  const banned = new Set(options.bannedConditionStems ?? DEFAULT_BANNED_CONDITION_STEMS);
  return defineRule({
    id: 'bucketkeep/test-naming',
    language: ['rust'],
    severity: 'error',
    card: {
      message:
        'A Rust test is named {outcome}_when_{condition}, at most 90 characters, with a concrete condition',
      remediation:
        'Rename the #[test] / #[tokio::test] fn to what it asserts, then the situation: `returns_none_when_path_is_empty`, `rejects_upload_when_token_expired`. Both halves are non-empty snake_case, the whole name is at most 90 characters, and the condition names the input or state, not just the call (`_when_called` / `_when_built` / `_when_formatted` are rejected; `_when_called_with_same_path` is fine). Update any nextest filter, skip-census entry or doc that names the old fn.',
      examples: {
        bad: '#[test] fn parse_empty() {}\n#[test] fn returns_a_value_when_queried() {}',
        good: '#[test] fn returns_none_when_input_is_empty() {}',
      },
    },
    gates: { pathMatches: ['**/*.rs'], fileContains: ['test'] },
    query: `(function_item) @fn`,
    check(ctx, m) {
      const fn = m.fn;
      if (fn === undefined || !hasAttribute(ctx, fn, TEST_ATTR_RE)) return;
      const name = fnName(ctx, fn);
      if (name === undefined) return;
      if (!NAME_RE.test(name)) {
        ctx.report(fn, { message: `test fn \`${name}\` is not named {outcome}_when_{condition}` });
        return;
      }
      if (name.length > MAX_NAME_LENGTH) {
        ctx.report(fn, {
          message: `test fn \`${name}\` is ${name.length} characters, longer than ${MAX_NAME_LENGTH}`,
        });
        return;
      }
      const condition = name.slice(name.lastIndexOf('_when_') + '_when_'.length);
      if (banned.has(condition)) {
        ctx.report(fn, {
          message: `test fn \`${name}\` has a bare vague stem \`${condition}\` as its condition; name the input or state`,
        });
      }
    },
  });
};
