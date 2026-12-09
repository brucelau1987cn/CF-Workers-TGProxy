import { describe, it, expect, vi, afterEach } from 'vitest';
import { readFileSync } from 'node:fs';
import worker, { _internals as I } from '../telegram_webproxy.js';

const SECRET = '00112233445566778899aabbccddeeff';
const BOOT = 'f3a9c0d2e5b714689fabcfedcba9876543210abcdef012345';
const HOST = 'tg.example.com';
const BASE = `https://${HOST}`;
const bytes = (n, seed = 1) => { const b = new Uint8Array(n); for (let i = 0; i < n; i++) b[i] = (i * seed * 31 + seed) & 0xff; return b; };
const hello = () => { const b = new Uint8Array(9); b[0] = 0x10; new DataView(b.buffer).setUint32(4, 1, false); b[8] = 1; return b; };
const post = (token, body, extra = {}) => new Request(`${BASE}/api/v1/session`, { method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/octet-stream' }, body, ...extra });

afterEach(() => vi.restoreAllMocks());

describe('frame codec', () => {
  it('round-trips a single frame', () => {
    const payload = bytes(300, 7);
    const [f] = I.frames(I.enc(2, 0x0a0b0c, payload));
    expect(f.type).toBe(2); expect(f.sid).toBe(0x0a0b0c); expect([...f.payload]).toEqual([...payload]);
  });
  it('round-trips several concatenated frames', () => {
    const a = I.enc(1, 1), b = I.enc(2, 2, bytes(10, 3)), c = I.enc(3, 3), d = I.enc(4, 4, new Uint8Array([0, 0, 0, 5]));
    const out = I.frames(I.cat(a, b, c, d));
    expect(out.map(f => [f.type, f.sid, f.payload.byteLength])).toEqual([[1, 1, 0], [2, 2, 10], [3, 3, 0], [4, 4, 4]]);
  });
  it('rejects truncated, unknown-type and oversized frames', () => {
    const f = I.enc(2, 1, bytes(40, 2));
    expect(() => I.frames(f.subarray(0, f.length - 1))).toThrow();
    const bad = I.enc(2, 1, bytes(8)); bad[0] = 9;
    expect(() => I.frames(bad)).toThrow();
    expect(() => I.enc(2, 1, new Uint8Array(1024 * 1024 + 1))).toThrow();
    expect(() => I.enc(2, 0x1000000)).toThrow();
  });
  it('check() validates payload rules', () => {
    expect(I.check({ type: 1, payload: new Uint8Array(0) })).toBe(0);
    expect(() => I.check({ type: 1, payload: bytes(1) })).toThrow();
    expect(() => I.check({ type: 2, payload: new Uint8Array(0) })).toThrow();
    const w = new Uint8Array(4); new DataView(w.buffer).setUint32(0, 1234, false);
    expect(I.check({ type: 4, payload: w })).toBe(1234);
    expect(() => I.check({ type: 4, payload: new Uint8Array(4) })).toThrow();
  });
});

describe('tokens', () => {
  it('bootstrap and session tokens verify only for their own kind', async () => {
    const boot = await I.mkBoot(BOOT), sess = await I.mkSess(BOOT);
    expect(await I.verify(boot, BOOT, 'bootstrap')).toBe(true);
    expect(await I.verify(sess, BOOT, 'session')).toBe(true);
    expect(await I.verify(boot, BOOT, 'session')).toBe(false);
    expect(await I.verify(sess, BOOT, 'bootstrap')).toBe(false);
    expect(await I.verify(sess, 'other-boot', 'session')).toBe(false);
  });
  it('rejects tampered / malformed tokens', async () => {
    const sess = await I.mkSess(BOOT);
    const flipped = (sess[0] === 'A' ? 'B' : 'A') + sess.slice(1);
    expect(await I.verify(flipped, BOOT, 'session')).toBe(false);
    expect(await I.verify('A'.repeat(43), BOOT, 'session')).toBe(false);
    expect(await I.verify(sess.slice(0, 42), BOOT, 'session')).toBe(false);
    expect(await I.verify(undefined, BOOT, 'session')).toBe(false);
  });
  it('honours expiry and the renewal grace window', async () => {
    const now = Date.now();
    const fresh = await I.mkToken(BOOT, 'session', now + 60_000, bytes(12));
    const stale = await I.mkToken(BOOT, 'session', now - 60_000, bytes(12));
    const ancient = await I.mkToken(BOOT, 'session', now - 10 * 60_000, bytes(12));
    expect(await I.verify(fresh, BOOT, 'session')).toBe(true);
    expect(await I.verify(stale, BOOT, 'session')).toBe(false);
    expect(await I.verify(stale, BOOT, 'session', 300)).toBe(true);
    expect(await I.verify(ancient, BOOT, 'session', 300)).toBe(false);
  });
  it('respects configured TTLs', async () => {
    const t = await I.mkSess(BOOT, 3600);
    const exp = new DataView(I.un64(t).buffer).getUint32(0);
    expect(exp - Math.floor(Date.now() / 1000)).toBeGreaterThan(3500);
  });
});

describe('AES-CTR stream cipher', () => {
  const key = bytes(32, 5), iv = bytes(16, 9);
  it('round-trips across arbitrary chunk boundaries', async () => {
    const data = bytes(5000, 11);
    const enc = I.mkCtr(key, iv), dec = I.mkCtr(key, iv);
    const parts = [1, 7, 15, 16, 17, 31, 33, 100, 1, 1000];
    let o = 0, cipher = new Uint8Array(0);
    for (const n of parts) { cipher = I.cat(cipher, await enc.crypt(data.subarray(o, o + n))); o += n; }
    cipher = I.cat(cipher, await enc.crypt(data.subarray(o)));
    const plain = await dec.crypt(cipher);
    expect([...plain]).toEqual([...data]);
  });
  it('big-endian counter increments and overflow throws', () => {
    const ctr = new Uint8Array(16); ctr[15] = 0xfe;
    I.step(ctr, 2);
    expect(ctr[15]).toBe(0); expect(ctr[14]).toBe(1);
    const max = new Uint8Array(16).fill(0xff);
    expect(() => I.step(max, 1)).toThrow();
  });
  it('obfuscation header: each direction round-trips, with and without secret', async () => {
    const head = I.mkHead(0xef, 4, true);
    expect(I.headOf(head)).toEqual({ mode: 0xef, target: 4, media: true });
    expect(head[0]).not.toBe(0xef);
    const data = bytes(777, 13);
    for (const secret of [new Uint8Array(0), bytes(16, 4)]) {
      for (const reverse of [false, true]) {
        const a = await I.cipher(head, secret, reverse), b = await I.cipher(head, secret, reverse);
        expect([...await b.crypt(await a.crypt(data))]).toEqual([...data]);
      }
    }
  });
  it('headOf rejects unknown tags and DCs', () => {
    const bad = I.mkHead(0xef, 0, false); bad.fill(0, 56, 60);
    expect(() => I.headOf(bad)).toThrow();
    const dc = I.mkHead(0xdd, 2, false); new DataView(dc.buffer).setInt16(60, 6, true);
    expect(() => I.headOf(dc)).toThrow();
  });
});

describe('MTProto packet splitter', () => {
  it('padded intermediate: reassembles across partial pushes', () => {
    const p = I.mkPkt(0xdd), payload = bytes(8, 2);
    const pkt = I.cat(new Uint8Array([9, 0, 0, 0]), payload, new Uint8Array([0]));
    expect(p.push(pkt.subarray(0, 2))).toEqual([]);
    expect(p.push(pkt.subarray(2, 6))).toEqual([]);
    const out = p.push(pkt.subarray(6));
    expect(out.length).toBe(1); expect([...out[0]]).toEqual([...pkt]);
    expect(p.push(pkt.subarray(0, 4))).toEqual([]);
  });
  it('quick-mode (0xef) short and long length headers', () => {
    const p = I.mkPkt(0xef), small = bytes(8, 1);
    const [a] = p.push(I.cat(new Uint8Array([2]), small));
    expect([...a]).toEqual([2, ...small]);
    const big = bytes(600, 1), hdr = new Uint8Array([0x7f, 150, 0, 0]);
    const [b] = p.push(I.cat(hdr, big));
    expect(b.byteLength).toBe(604);
    expect(() => p.push(new Uint8Array([0]))).toThrow();
  });
});

describe('config + parsing helpers', () => {
  it('getKey / hostOf validation', () => {
    expect(I.getKey(SECRET.toUpperCase()).byteLength).toBe(16);
    expect(I.getKey(`dd${SECRET}`, true).byteLength).toBe(17);
    expect(I.getKey(`dd${SECRET}`).byteLength).toBe(16);
    expect(() => I.getKey('abc')).toThrow();
    expect(I.hostOf(' A.BC ')).toBe('a.bc');
    expect(() => I.hostOf('localhost')).toThrow();
    expect(() => I.hostOf('a.b:80')).toThrow();
    expect(() => I.hostOf('a..b')).toThrow();
  });
  it('mkCfg applies defaults, overrides and rejects bad values', () => {
    const d = I.mkCfg({ SECRET, BOOT });
    expect(d.opt).toEqual({ dnPack: 32768, upPack: 20480, dnMs: 1, bootTtl: 120, sessTtl: 300, upInflight: 16777216 });
    expect(d.log('x')).toBeUndefined();
    const o = I.mkCfg({ SECRET, BOOT, DN_PACK: '4096', UP_PACK: 'bad', SESSION_TTL: '900', BOOT_TTL: '1', UP_INFLIGHT: '99999999999', DEBUG: 'on' });
    expect(o.opt.dnPack).toBe(4096); expect(o.opt.upPack).toBe(20480); expect(o.opt.sessTtl).toBe(900);
    expect(o.opt.bootTtl).toBe(120); expect(o.opt.upInflight).toBe(16777216);
    const spy = vi.spyOn(console, 'log').mockImplementation(() => {});
    o.log('probe', { a: 1 });
    expect(JSON.parse(spy.mock.calls[0][0])).toMatchObject({ ev: 'probe', a: 1 });
  });
  it('mkCfg requires SECRET and BOOT', () => {
    expect(() => I.mkCfg({ BOOT })).toThrow();
    expect(() => I.mkCfg({ SECRET })).toThrow();
  });
  it('readSmall caps the body with and without Content-Length', async () => {
    const small = await I.readSmall(new Request('https://x/', { method: 'POST', body: bytes(9) }), 1024);
    expect(small.byteLength).toBe(9);
    expect(await I.readSmall(new Request('https://x/', { method: 'POST', body: bytes(2048) }), 1024)).toBeNull();
    expect(await I.readSmall(new Request('https://x/', { method: 'POST', body: bytes(9), headers: { 'Content-Length': '9999' } }), 1024)).toBeNull();
  });
});

describe('HTTP routes', () => {
  it('health reflects config validity', async () => {
    expect((await worker.fetch(new Request(`${BASE}/health`), {})).status).toBe(500);
    const res = await worker.fetch(new Request(`${BASE}/health`), { SECRET, BOOT });
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ ok: true });
  });
  it('serves the proxy page only for a valid bridge capability', async () => {
    const cap = await I.mkCap(SECRET, HOST);
    const res = await worker.fetch(new Request(`${BASE}/?bridge=${cap}`), { SECRET, BOOT });
    expect(res.status).toBe(200);
    const csp = res.headers.get('Content-Security-Policy');
    expect(csp).toMatch(/script-src 'nonce-[A-Za-z0-9_-]{24}'/);
    const html = await res.text();
    expect(html.replaceAll(html.match(/nonce="([^"]+)"/)[1], '')).not.toContain('__'); // the random nonce may itself contain '__'
    const script = html.match(/<script nonce="([^"]+)">([\s\S]*?)<\/script>/);
    expect(script[1].length).toBe(24);
    expect(() => new Function(script[2])).not.toThrow();
    expect(script[2]).toContain('function renew()');
    expect(script[2]).toContain('ttl=300000');
    const other = await worker.fetch(new Request(`${BASE}/?bridge=${'A'.repeat(43)}`), { SECRET, BOOT });
    expect(await other.text()).not.toContain('<script');
    const head = await worker.fetch(new Request(`${BASE}/?bridge=${cap}`, { method: 'HEAD' }), { SECRET, BOOT });
    expect(head.status).toBe(200); expect(await head.text()).toBe('');
  });
  it('session: create with bootstrap, renew with session token', async () => {
    const boot = await I.mkBoot(BOOT);
    const res = await worker.fetch(post(boot, hello()), { SECRET, BOOT });
    expect(res.status).toBe(200);
    expect(res.headers.get('X-Carrier-Mode')).toBe('websocket-lanes');
    const token = res.headers.get('X-Session-Token');
    expect(await I.verify(token, BOOT, 'session')).toBe(true);
    expect([...new Uint8Array(await res.arrayBuffer())]).toEqual([17, 0, 0, 0, 0, 0, 0, 0]);
    const again = await worker.fetch(post(token, hello()), { SECRET, BOOT });
    expect(again.status).toBe(200);
    const next = again.headers.get('X-Session-Token');
    expect(next).not.toBe(token);
    expect(await I.verify(next, BOOT, 'session')).toBe(true);
  });
  it('session: a token past its expiry can still be renewed within one grace TTL', async () => {
    const stale = await I.mkToken(BOOT, 'session', Date.now() - 60_000, bytes(12));
    const res = await worker.fetch(post(stale, hello()), { SECRET, BOOT, SESSION_TTL: '300' });
    expect(res.status).toBe(200);
    const ancient = await I.mkToken(BOOT, 'session', Date.now() - 30 * 60_000, bytes(12));
    expect((await worker.fetch(post(ancient, hello()), { SECRET, BOOT })).status).toBe(404);
  });
  it('session: denies bad auth, oversize or malformed bodies', async () => {
    const boot = await I.mkBoot(BOOT);
    expect((await worker.fetch(post('A'.repeat(43), hello()), { SECRET, BOOT })).status).toBe(404);
    expect((await worker.fetch(post(boot, bytes(2048)), { SECRET, BOOT })).status).toBe(404);
    expect((await worker.fetch(post(boot, hello(), { headers: { Authorization: `Bearer ${boot}`, 'Content-Type': 'application/octet-stream', 'Content-Length': '99999' } }), { SECRET, BOOT })).status).toBe(404);
    const bad = hello(); bad[8] = 2;
    expect((await worker.fetch(post(boot, bad), { SECRET, BOOT })).status).toBe(404);
    const noType = new Request(`${BASE}/api/v1/session`, { method: 'POST', headers: { Authorization: `Bearer ${boot}` }, body: hello() });
    expect((await worker.fetch(noType, { SECRET, BOOT })).status).toBe(404);
    expect((await worker.fetch(new Request(`${BASE}/api/v1/session`, { method: 'GET' }), { SECRET, BOOT })).status).toBe(404);
  });
  it('session: DELETE marks the lease deleted', async () => {
    const token = await I.mkSess(BOOT);
    const del = () => new Request(`${BASE}/api/v1/session`, { method: 'DELETE', headers: { Authorization: `Bearer ${token}` } });
    expect((await worker.fetch(del(), { SECRET, BOOT })).status).toBe(204);
    const bogus = new Request(`${BASE}/api/v1/session`, { method: 'DELETE', headers: { Authorization: 'Bearer nope' } });
    expect((await worker.fetch(bogus, { SECRET, BOOT })).status).toBe(404);
  });
  it('lane websocket rejects non-upgrade and bad protocol requests', async () => {
    const token = await I.mkSess(BOOT);
    expect((await worker.fetch(new Request(`${BASE}/api/v1/ws`), { SECRET, BOOT })).status).toBe(404);
    const req = new Request(`${BASE}/api/v1/ws`, { headers: { Upgrade: 'websocket', 'Sec-WebSocket-Protocol': `tproxy-lane-v1.${'A'.repeat(43)}.1` } });
    expect((await worker.fetch(req, { SECRET, BOOT })).status).toBe(404);
    const sid = `tproxy-lane-v1.${token}.1`;
    const ok = new Request(`${BASE}/api/v1/ws`, { headers: { Upgrade: 'websocket', 'Sec-WebSocket-Protocol': sid, Origin: 'https://evil.example' } });
    expect((await worker.fetch(ok, { SECRET, BOOT })).status).toBe(404);
  });
  it('unknown paths 404', async () => {
    expect((await worker.fetch(new Request(`${BASE}/nope`), { SECRET, BOOT })).status).toBe(404);
  });
  it('DEBUG emits structured JSON logs', async () => {
    const spy = vi.spyOn(console, 'log').mockImplementation(() => {});
    const boot = await I.mkBoot(BOOT);
    await worker.fetch(post(boot, hello()), { SECRET, BOOT, DEBUG: '1' });
    await worker.fetch(post('A'.repeat(43), hello()), { SECRET, BOOT, DEBUG: '1' });
    const events = spy.mock.calls.map(c => JSON.parse(c[0]));
    expect(events.map(e => e.ev)).toEqual(['session_create', 'session_denied']);
    expect(events[0].renew).toBe(false);
    expect(typeof events[0].t).toBe('string');
  });
});

describe('Cloudflare runtime compatibility', () => {
  // workerd's DataView constructor only accepts an ArrayBuffer; Node and browsers also accept a
  // typed array, so a `new DataView(someUint8Array)` passes every other test and still throws in production.
  it('every DataView is built on an ArrayBuffer, never on a typed array', () => {
    const src = readFileSync(new URL('../telegram_webproxy.js', import.meta.url), 'utf8');
    const args = [...src.matchAll(/new DataView\(((?:[^(),]|\([^()]*\))+)/g)].map(m => m[1].trim());
    expect(args.length).toBeGreaterThan(5);
    const arrayBuffers = new Set(['v', 'b']); // declared as `new ArrayBuffer(...)` in the page script
    for (const arg of args) expect(arrayBuffers.has(arg) || arg.endsWith('.buffer'), `new DataView(${arg})`).toBe(true);
  });
});
