// lanekeep/rules/secret-fields.rule.ts
import { defineRule } from 'lanekeep';

const SECRET_NAME_RE = /(?:^|_)(?:secret|password|passphrase|token|master_key|secret_key|private_key)(?:$|_)/;
/** Field names that look secret but are not (pagination and lease tokens are public). */
const PUBLIC_NAMES = new Set([
  'continuation_token',
  'next_continuation_token',
  'start_after_token',
  'lease_token',
  'token_count',
]);

export default defineRule({
  id: 'bucketkeep/secret-fields',
  language: ['rust'],
  severity: 'error',
  card: {
    message: 'A field that holds a secret has type `Secret`, so it is redacted and zeroized',
    remediation:
      'Change the field type to `crate::Secret` (or `Option<Secret>`). `Secret` prints as `Secret(**redacted**)`, compares in constant time and wipes its bytes on drop; a `String` or `Vec<u8>` does none of that and leaks through `Debug`, logs and error messages.',
    examples: {
      bad: 'struct Credentials { secret_key: String }',
      good: 'struct Credentials { secret_key: Secret }',
    },
  },
  gates: { pathMatches: ['**/*.rs'] },
  query: `(field_declaration name: (field_identifier) @name type: (_) @ty) @field`,
  check(ctx, m) {
    if (m.name === undefined || m.ty === undefined || m.field === undefined) return;
    const name = ctx.text(m.name) ?? '';
    if (PUBLIC_NAMES.has(name) || !SECRET_NAME_RE.test(name)) return;
    const ty = (ctx.text(m.ty) ?? '').replace(/\s+/g, '');
    if (/^(?:Option<)?(?:&(?:'\w+)?)?(?:crate::|bucketkeep::)?(?:secret::)?Secret>?$/.test(ty)) return;
    ctx.report(m.field, { message: `field \`${name}: ${ty}\` holds a secret but is not \`Secret\`` });
  },
});
