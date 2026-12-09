// End-to-end probe against a deployed worker: emulates the Telegram client's webview and
// performs a real MTProto handshake (req_pq_multi -> resPQ) through lanes to several DCs.
// The unit tests cannot catch runtime-only differences (e.g. workerd rejecting new DataView(typedArray)),
// so run this after every deploy:   TGPROXY_HOST=... TGPROXY_SECRET=... npm run probe
import WebSocket from 'ws';
import { _internals as I } from '../telegram_webproxy.js';

const HOST = process.env.TGPROXY_HOST, SECRET = process.env.TGPROXY_SECRET;
if (!HOST || !SECRET) { console.error('set TGPROXY_HOST and TGPROXY_SECRET'); process.exit(2); }
const BASE = `https://${HOST}`;
const hex = b => Buffer.from(b).toString('hex');
const out = { host: HOST };
let failed = false;

// 1. bridge page (signature is derived from SECRET + host, like the client does)
const cap = await I.mkCap(SECRET, HOST);
let r = await fetch(`${BASE}/?bridge=${cap}`);
const html = await r.text();
const bm = /boot=("([A-Za-z0-9_-]+)"|[A-Za-z0-9_-]+)/.exec(html);
out.bridge = { status: r.status, bootstrap: !!bm };
const bad = await fetch(`${BASE}/?bridge=${'A'.repeat(43)}`);
out.bridge.unsigned_page_has_no_script = !(await bad.text()).includes('<script');
if (r.status !== 200 || !bm) failed = true;
const boot = bm[2] ?? bm[1];

// 2. session
const hello = () => { const b = new Uint8Array(9); b[0] = 0x10; new DataView(b.buffer).setUint32(4, 1, false); b[8] = 1; return b; };
const post = (token, body, method = 'POST') => fetch(`${BASE}/api/v1/session`, { method, headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/octet-stream' }, body });
r = await post(boot, hello());
const token = r.headers.get('X-Session-Token');
out.session = { status: r.status, carrier: r.headers.get('X-Carrier-Mode'), token: !!token };
if (r.status !== 200 || !token) { failed = true; console.log(JSON.stringify(out, null, 1)); process.exit(1); }

// 3. one lane per DC: obfuscated req_pq_multi must come back as resPQ echoing our nonce
const key = I.getKey(SECRET, true);
const lane = (sid, dcIdx) => new Promise(resolve => {
  const ws = new WebSocket(`wss://${HOST}/api/v1/ws`, `tproxy-lane-v1.${token}.${sid}`);
  ws.binaryType = 'nodebuffer';
  const t0 = Date.now(), res = { lane: sid, dc: dcIdx + 1 }, parts = [];
  let cd, nonce, done = false;
  const finish = () => { if (done) return; done = true; res.ms = Date.now() - t0; try { ws.close(); } catch {} resolve(res); };
  const timer = setTimeout(() => { res.error = 'timeout'; finish(); }, 12000);
  ws.on('open', async () => {
    ws.send(I.enc(1, sid));
    const head = I.mkHead(0xef, dcIdx, false);
    const cr = await I.cipher(head, key, false);
    cd = await I.cipher(head, key, true);
    const wire = await cr.crypt(head); wire.set(head.subarray(0, 56));
    // unencrypted MTProto message (all integers little-endian): auth_key_id=0 | msg_id | body_len=20 | req_pq_multi(nonce)
    const pkt = new Uint8Array(40), v = new DataView(pkt.buffer);
    v.setBigUint64(8, (BigInt(Math.floor(Date.now() / 1000)) << 32n) | 0x40000003n, true);
    v.setUint32(16, 20, true); v.setUint32(20, 0xbe7e8ef1, true);
    nonce = crypto.getRandomValues(new Uint8Array(16)); pkt.set(nonce, 24);
    ws.send(I.enc(2, sid, I.cat(wire, await cr.crypt(I.cat(new Uint8Array([10]), pkt)))));
  });
  ws.on('message', async (d, isBinary) => {
    if (!isBinary || !cd) return;
    try {
      for (const f of I.frames(new Uint8Array(d))) if (f.type === 2) parts.push(f.payload);
      if (!parts.length) return;
      const plain = new Uint8Array(await cd.crypt(I.cat(...parts)));
      const n = (plain[0] & 0x7f) * 4;
      if (plain.byteLength < 1 + n) return;
      const body = plain.subarray(1, 1 + n);
      res.resPQ = hex(body.subarray(20, 24)) === '63241605';
      res.nonce_echoed = hex(body.subarray(24, 40)) === hex(nonce);
      clearTimeout(timer); finish();
    } catch (e) { res.error = 'parse: ' + e.message; }
  });
  ws.on('close', code => { res.ws_close_code = code; clearTimeout(timer); finish(); });
  ws.on('error', e => { res.error = e.message; clearTimeout(timer); finish(); });
});
out.lanes = [];
for (const [sid, dc] of [[1, 0], [2, 1], [3, 3]]) { const l = await lane(sid, dc); out.lanes.push(l); if (!l.resPQ || !l.nonce_echoed) failed = true; }

// 4. session renewal, bogus token rejection, delete
const rr = await post(token, hello());
out.renew = { status: rr.status, new_token: rr.headers.get('X-Session-Token') !== token };
const next = rr.headers.get('X-Session-Token') ?? token;
await new Promise(resolve => {
  const ws = new WebSocket(`wss://${HOST}/api/v1/ws`, `tproxy-lane-v1.${'A'.repeat(43)}.1`);
  ws.on('unexpected-response', (_, res) => { out.bogus_token_status = res.statusCode; ws.terminate(); resolve(); });
  ws.on('open', () => { out.bogus_token_status = 'ACCEPTED'; ws.close(); resolve(); });
  ws.on('error', () => {});
});
out.session_delete_status = (await post(next, null, 'DELETE')).status;
if (rr.status !== 200 || !out.renew.new_token || out.bogus_token_status === 'ACCEPTED' || out.session_delete_status !== 204) failed = true;

out.result = failed ? 'FAIL' : 'PASS';
console.log(JSON.stringify(out, null, 1));
process.exit(failed ? 1 : 0);
