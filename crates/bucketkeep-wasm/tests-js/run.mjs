// Loads the built module, drives it through the JSON ABI against an in-memory S3 stub, and
// checks a put/sync/get round trip between two replicas plus signing with s3.prepare.
//
// usage: node run.mjs [path/to/bucketkeep_wasm.wasm]
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const wasmPath =
  process.argv[2] ??
  fileURLToPath(new URL('../../../target/wasm32-unknown-unknown/wasm/bucketkeep_wasm.wasm', import.meta.url));

// ---- a tiny S3 (path-style, one bucket, no signature check) ----
const objects = new Map(); // key -> { body: Uint8Array, etag, modified: Date }
let clockMs = Date.UTC(2026, 10, 29, 12, 0, 0);
const xmlEscape = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const enc = new TextEncoder();
const dec = new TextDecoder();
const b64 = (bytes) => Buffer.from(bytes).toString('base64');
const unb64 = (s) => new Uint8Array(Buffer.from(s, 'base64'));
let etagSeq = 0;

function s3(req) {
  const url = new URL(req.url);
  const [, bucket, ...rest] = url.pathname.split('/');
  const key = decodeURIComponent(rest.join('/'));
  const headers = Object.fromEntries(req.headers.map(([k, v]) => [k.toLowerCase(), v]));
  const reply = (status, body = new Uint8Array(), extra = []) => ({
    status,
    headers: [['date', new Date(clockMs).toUTCString()], ...extra],
    body_b64: b64(body),
  });
  const error = (status, code) =>
    reply(status, req.method === 'HEAD' ? new Uint8Array() : enc.encode(`<Error><Code>${code}</Code><Message>${code}</Message></Error>`));
  if (bucket !== 'bkt') return error(404, 'NoSuchBucket');
  if (key === '' && req.method === 'GET' && url.searchParams.get('list-type') === '2') {
    const prefix = url.searchParams.get('prefix') ?? '';
    const delimiter = url.searchParams.get('delimiter');
    const after = url.searchParams.get('start-after') ?? '';
    const contents = [];
    const prefixes = new Set();
    for (const k of [...objects.keys()].sort()) {
      if (!k.startsWith(prefix) || k <= after) continue;
      const tail = k.slice(prefix.length);
      if (delimiter && tail.includes(delimiter)) {
        prefixes.add(prefix + tail.slice(0, tail.indexOf(delimiter) + 1));
        continue;
      }
      const o = objects.get(k);
      contents.push(
        `<Contents><Key>${xmlEscape(k)}</Key><LastModified>${o.modified.toISOString()}</LastModified><ETag>${o.etag}</ETag><Size>${o.body.length}</Size></Contents>`,
      );
    }
    const cps = [...prefixes].map((p) => `<CommonPrefixes><Prefix>${xmlEscape(p)}</Prefix></CommonPrefixes>`);
    const xml = `<ListBucketResult><Name>bkt</Name><Prefix>${xmlEscape(prefix)}</Prefix><KeyCount>${contents.length}</KeyCount><IsTruncated>false</IsTruncated>${contents.join('')}${cps.join('')}</ListBucketResult>`;
    return reply(200, enc.encode(xml));
  }
  const o = objects.get(key);
  switch (req.method) {
    case 'PUT': {
      if (headers['if-none-match'] === '*' && o) return error(412, 'PreconditionFailed');
      if (headers['if-match'] && (!o || o.etag !== headers['if-match'])) return error(412, 'PreconditionFailed');
      const etag = `"e${++etagSeq}"`;
      objects.set(key, { body: unb64(req.body_b64), etag, modified: new Date(clockMs) });
      return reply(200, new Uint8Array(), [['etag', etag]]);
    }
    case 'GET':
    case 'HEAD':
      if (!o) return error(404, 'NoSuchKey');
      return reply(200, req.method === 'GET' ? o.body : new Uint8Array(), [
        ['etag', o.etag],
        ['content-length', String(o.body.length)],
        ['last-modified', o.modified.toUTCString()],
      ]);
    case 'DELETE':
      objects.delete(key);
      return reply(204);
    default:
      return error(501, 'NotImplemented');
  }
}

// ---- host bindings ----
let exports;
const memory = () => new Uint8Array(exports.memory.buffer);
const unpack = (packed) => [Number(packed >> 32n), Number(packed & 0xffffffffn)];
function readOwned(packed) {
  const [ptr, len] = unpack(packed);
  const out = dec.decode(memory().slice(ptr, ptr + len));
  exports.bk_free(ptr, len);
  return out;
}
function writeNew(text) {
  const bytes = enc.encode(text);
  const ptr = exports.bk_alloc(bytes.length);
  memory().set(bytes, ptr);
  return [ptr, bytes.length];
}
let httpCalls = 0;
const host = {
  bucketkeep_host: {
    http_send(ptr, len) {
      httpCalls++;
      const req = JSON.parse(dec.decode(memory().slice(ptr, ptr + len)));
      const [rptr, rlen] = writeNew(JSON.stringify(s3(req)));
      return (BigInt(rptr) << 32n) | BigInt(rlen);
    },
    now_ms: () => BigInt(clockMs),
  },
};

const { instance } = await WebAssembly.instantiate(readFileSync(wasmPath), host);
exports = instance.exports;

function call(op, args = {}) {
  const [ptr, len] = writeNew(JSON.stringify({ op, args }));
  const answer = JSON.parse(readOwned(exports.bk_call(ptr, len)));
  exports.bk_free(ptr, len);
  return answer;
}
function ok(op, args) {
  const a = call(op, args);
  assert.equal(a.ok, true, `${op}: ${JSON.stringify(a.error)}`);
  return a.result;
}

const config = (client) => ({
  client_id: client,
  endpoint: 'http://127.0.0.1:9000',
  bucket: 'bkt',
  access_key_id: 'ak',
  secret_access_key: 'sk-never-printed',
});

// version
const version = readOwned(exports.bk_version());
assert.equal(ok('version').version, version);

// s3.prepare signs without the host
const before = httpCalls;
const signed = ok('s3.prepare', {
  config: config('c'),
  now_ms: clockMs,
  request: { method: 'GET', key: 'a b.txt', query: [], headers: [] },
});
assert.equal(httpCalls, before);
assert.equal(signed.url, 'http://127.0.0.1:9000/bkt/a%20b.txt');
assert.ok(signed.headers.some(([k, v]) => k.toLowerCase() === 'authorization' && v.startsWith('AWS4-HMAC-SHA256')));
assert.ok(!JSON.stringify(signed).includes('sk-never-printed'));

// two replicas round trip
const a = ok('replica.open', { config: config('a') }).handle;
const b = ok('replica.open', { config: config('b') }).handle;
const payload = enc.encode('hello from node '.repeat(500));
ok('replica.put', { handle: a, path: 'notes/hello.txt', data_b64: b64(payload) });
assert.equal(ok('replica.sync', { handle: a }).pushed, 1);
ok('replica.sync', { handle: b });
const got = unb64(ok('replica.get', { handle: b, path: 'notes/hello.txt' }).data_b64);
assert.deepEqual(got, payload);
assert.deepEqual(ok('replica.list', { handle: b, prefix: '' }).map((e) => e.path), ['notes/hello.txt']);

// namespaces are discovered under a prefix, and the replica reports its id
assert.deepEqual(ok('namespaces', { config: config('a'), root_prefix: '' }).namespaces, ['']);
const c = ok('replica.open', { config: config('a'), options: { prefix: 'team/c' } }).handle;
assert.deepEqual(
  ok('namespaces', { config: config('a'), root_prefix: 'team/' }).namespaces,
  ['team/c'],
);
ok('replica.close', { handle: c });

// errors are values, not traps
assert.equal(call('replica.get', { handle: b, path: 'missing' }).error.kind, 'not_found');
assert.equal(call('nope').error.kind, 'invalid_input');

console.log(`ok: wasm ${version}, ${httpCalls} host http calls, ${objects.size} objects`);
