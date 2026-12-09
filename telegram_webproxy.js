const VERSION = '1.2.0';
const CFG = { dnPack: 32 * 1024, upPack: 20 * 1024, dnMs: 1, bootTtl: 120, sessTtl: 300, upInflight: 16 * 1024 * 1024 };
export default { fetch: async (req, env, ctx) => { ENV = env; CTX = ctx; const res = await route(req, env); note('http_' + res.status); return res; } };
const txt = new TextEncoder(), dec = new TextDecoder(), nil = new Uint8Array(0), badHead = new Set(['HEAD', 'POST', 'GET ', 'OPTI']);
const CRYPTO = globalThis.crypto, macKeys = new Map(), leases = new Map(); let inflight = 0;
// Per-isolate counters for the optional status panel (see PANEL_PATH). Aggregate numbers only: never tokens or addresses.
const STATS = { since: 0, last: 0, up: 0, dn: 0, events: {}, live: new Set() };
const note = (ev, n = 1) => { if (!STATS.since) STATS.since = Date.now(); STATS.events[ev] = (STATS.events[ev] || 0) + n; STATS.last = Date.now(); };
// Cross-isolate sharing of the live counters, through D1 (binding PANEL_DB, optional). One row per isolate, rewritten
// while lanes are open; the panel merges every row refreshed within SHARE_STALE_MS. Aggregate numbers only.
const SHARE_MS = 20000, SHARE_STALE_MS = 90000, SHARE_KEEP_MS = 5 * 60000;
let ENV = null, CTX = null, shareTimer = 0, shareLast = 0;
let IID = ''; const iid = () => IID || (IID = crypto.randomUUID()); // no randomness at global scope in workerd
async function shareFlush(force) {
  const db = ENV && ENV.PANEL_DB; if (!db) return;
  const now = Date.now(); if (!force && now - shareLast < 5000) return; shareLast = now;
  const snap = statsJson(); delete snap.ok; delete snap.version;
  try { await db.batch([db.prepare('insert into live(iid, updated, stats) values(?, ?, ?) on conflict(iid) do update set updated=excluded.updated, stats=excluded.stats').bind(iid(), now, JSON.stringify(snap)), db.prepare('delete from live where updated < ?').bind(now - SHARE_KEEP_MS)]); } catch {}
}
function shareKick() {
  if (!(ENV && ENV.PANEL_DB)) return;
  if (CTX) CTX.waitUntil(shareFlush(true)); else shareFlush(true);
  if (shareTimer) return;
  shareTimer = setInterval(() => { const p = STATS.live.size ? shareFlush() : (clearInterval(shareTimer), shareTimer = 0, shareFlush(true)); if (CTX) CTX.waitUntil(p); }, SHARE_MS);
}
// Failure events worth keeping for the panel: codes, byte counts and timings only. Kept 6 hours, best effort.
const EV_KEEP = new Set(['dial_fail', 'credit_exceeded', 'upstream_closed', 'session_denied', 'lane_close']);
let lastShort = 0;
const record = (db, ev, f) => {
  if (!db) return;
  const short = ev === 'lane_close' && f && f.ms < 15000; // a lane that drops within 15 s of opening: the usual shape of 'connects but Telegram stays offline'
  const keep = ev === 'dial' ? !!f && f.ok === false : EV_KEEP.has(ev) && (short || !(ev === 'lane_close' && f && f.code === 1000));
  if (!keep) return; if (short && Date.now() - lastShort < 2000) return; if (short) lastShort = Date.now(); // at most one short-close row per isolate every 2 s
  const now = Date.now(), p = db.batch([db.prepare('insert into ev(ts, ev, data) values(?, ?, ?)').bind(now, ev, JSON.stringify(f || {})), db.prepare('delete from ev where ts < ?').bind(now - 6 * 3600000)]).catch(() => {});
  if (CTX) CTX.waitUntil(p);
};
async function sharedStats(cfg) {
  const local = statsJson();
  if (!(cfg.d1 && cfg.panel)) return { ...local, shared: 'off' };
  try {
    let sessions = local.active.sessions, lanesN = local.active.lanes, inflight = local.active.inflight, up = local.traffic.up, dn = local.traffic.dn, since = local.since, last = local.last, n = 1;
    const events = { ...local.events }, lanes = local.lanes.map(l => ({ ...l, i: 1 }));
    const dial = { ok: local.dial.ok, msSum: local.dial.msSum, fail: { ...local.dial.fail } };
    const res = await cfg.d1.batch([cfg.d1.prepare('select iid, updated, stats from live where updated >= ? order by updated desc').bind(Date.now() - SHARE_STALE_MS), cfg.d1.prepare('select ts, ev, data from ev order by ts desc limit 40')]);
    const recent = [];
    for (const r of (res[1] && res[1].results) || []) { try { recent.push({ t: r.ts, ev: r.ev, ...JSON.parse(r.data) }); } catch {} }
    for (const r of (res[0] && res[0].results) || []) {
      if (r.iid === iid()) continue; let x; try { x = JSON.parse(r.stats); } catch { continue; } n++;
      sessions += (x.active && x.active.sessions) || 0; lanesN += (x.active && x.active.lanes) || 0; inflight += (x.active && x.active.inflight) || 0; up += (x.traffic && x.traffic.up) || 0; dn += (x.traffic && x.traffic.dn) || 0;
      if (x.since && (!since || x.since < since)) since = x.since; if (x.last > last) last = x.last;
      for (const [k, v] of Object.entries(x.events || {})) events[k] = (events[k] || 0) + v;
      if (x.dial) { dial.ok += x.dial.ok || 0; dial.msSum += x.dial.msSum || 0; for (const [k, v] of Object.entries(x.dial.fail || {})) dial.fail[k] = (dial.fail[k] || 0) + v; }
      for (const l of x.lanes || []) lanes.push({ ...l, i: n, ageMs: l.ageMs + (Date.now() - r.updated) });
    }
    return { ...local, shared: 'on', instances: n, since, last, dial, active: { sessions, lanes: lanesN, inflight }, traffic: { up, dn }, events, lanes, recent };
  } catch { return { ...local, shared: 'error' }; }
}
const reply = (body = null, status = 404) => new Response(body, { status });
function u8(v) { if (v instanceof Uint8Array && v.constructor === Uint8Array) return v; if (v instanceof ArrayBuffer) return new Uint8Array(v); if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength); throw TypeError(); }
const dup = v => u8(v).slice();
function cat(...args) { const parts = args.filter(v => v?.byteLength).map(u8); const out = new Uint8Array(parts.reduce((total, part) => total + part.byteLength, 0)); let o = 0; for (const part of parts) { out.set(part, o); o += part.byteLength; } return out; }
const hex = v => Uint8Array.from({ length: v.length / 2 }, (_, i) => Number.parseInt(v.slice(i * 2, i * 2 + 2), 16));
function b64(v) { const b = v instanceof Uint8Array ? v : new Uint8Array(v); return btoa(String.fromCharCode(...b)).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, ''); }
const un64 = v => { const s = v.replaceAll('-', '+').replaceAll('_', '/'); return Uint8Array.from(atob(s + '='.repeat((4 - s.length % 4) % 4)), c => c.charCodeAt(0)); };
const rand = n => CRYPTO.getRandomValues(new Uint8Array(n));
const wake = st => { const { wake: ok } = st; st.wake = null; ok?.(); };
const isType = t => t === 1 || t === 2 || t === 3 || t === 4 || t === 17;
function enc(type, sid, data = nil) { const body = u8(data); if (!isType(type)) throw RangeError(); if (!Number.isInteger(sid) || sid < 0 || sid > 0xffffff) { throw RangeError(); } if (body.byteLength > 1024 * 1024) throw RangeError(); const frame = new Uint8Array(8 + body.byteLength); frame[0] = type; frame[1] = sid >>> 16; frame[2] = sid >>> 8; frame[3] = sid; new DataView(frame.buffer).setUint32(4, body.byteLength, false); frame.set(body, 8); return frame; }
function getFrame(b, o, view = new DataView(b.buffer, b.byteOffset, b.byteLength)) { if (b.byteLength - o < 8) return null; const type = b[o]; if (!isType(type)) throw Error(); const sid = (b[o + 1] << 16) | (b[o + 2] << 8) | b[o + 3]; const n = view.getUint32(o + 4, false); if (n > 1024 * 1024) throw Error(); const total = 8 + n; if (b.byteLength - o < total) return null; return { frame: { type, sid, payload: b.subarray(o + 8, o + total) }, consumed: total }; }
function frames(v) { const src = u8(v), out = []; if (src.byteLength) { const view = new DataView(src.buffer, src.byteOffset, src.byteLength); for (let o = 0; o < src.byteLength;) { const part = getFrame(src, o, view); if (!part) throw Error(); if (out.length >= 4096) throw Error(); out.push(part.frame); o += part.consumed; } } return out; }
function win(data) { const body = u8(data); if (body.byteLength !== 4) throw Error(); const n = new DataView(body.buffer, body.byteOffset, 4).getUint32(0, false); if (!n) throw Error(); return n; }
function check(frame) { const { type, payload: data } = frame; if (type === 1 || type === 3) { if (data.byteLength) throw Error(); return 0; } if (type === 2) { if (!data.byteLength) throw Error(); return 0; } if (type === 4) return win(data); throw Error(); }
const i16 = (b, o) => (b[o] | b[o + 1] << 8) << 16 >> 16;
function headOf(head) { const tag = new DataView(head.buffer, head.byteOffset, head.byteLength).getUint32(56, true); const mode = tag === 0xefefefef ? 0xef : tag === 0xeeeeeeee ? 0xee : tag === 0xdddddddd ? 0xdd : 0; if (!mode) throw Error(); const dc = i16(head, 60); const target = Math.abs(dc) - 1; if (target < 0 || target >= 5) throw Error(); return { mode, target, media: dc < 0 }; }
function mkHead(mode, target, media) { const head = new Uint8Array(64); do { CRYPTO.getRandomValues(head); } while ( head[0] === 0xef || badHead.has(dec.decode(head.subarray(0, 4))) || head.subarray(4, 8).every(v => v === 0) ); head.fill(mode, 56, 60); new DataView(head.buffer).setInt16(60, (target + 1) * (media ? -1 : 1), true); return head; }
function getKey(v, keepTag = false) { const str = String(v || '').trim().toLowerCase(); if (!/^(?:[0-9a-f]{32}|(?:dd|ee|ef)[0-9a-f]{32})$/.test(str)) { throw Error(); } return hex(keepTag && str.length === 34 && str.startsWith('dd') ? str : str.slice(-32)); }
function hostOf(v) { const host = String(v || '').trim().toLowerCase().replace(/\.$/, ''); const labels = host.split('.'); if (!host.includes('.') || host.length > 253 || host.includes(':') || labels.some(label => !/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label))) { throw Error(); } return host; }
const macKey = (raw, id) => { let key = macKeys.get(id); if (!key) macKeys.set(id, key = CRYPTO.subtle.importKey('raw', u8(raw), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign'])); return key; };
const sign = async (key, v) => new Uint8Array(await CRYPTO.subtle.sign('HMAC', await key, u8(v)));
async function mac(boot, kind, body) { const prefix = txt.encode(`${kind}\n`); const msg = new Uint8Array(prefix.byteLength + body.byteLength); msg.set(prefix); msg.set(body, prefix.byteLength); return (await sign( macKey(txt.encode(boot), `token:${boot}`), msg, )).slice(0, 16); }
async function mkToken(boot, kind, expAt, nonce) { const body = new Uint8Array(4 + 12); const exp = Math.ceil(expAt / 1000); new DataView(body.buffer).setUint32(0, exp, false); body.set(nonce, 4); const token = new Uint8Array(32); token.set(body); token.set(await mac(boot, kind, body), body.byteLength); return b64(token); }
const mkBoot = async (boot, ttl = CFG.bootTtl) => mkToken(boot, 'bootstrap', Date.now() + ttl * 1000, rand(12));
async function verify(v, boot, kind, graceSec = 0) { if (typeof v !== 'string' || !/^[A-Za-z0-9_-]{43}$/.test(v)) return false; let token; try { token = un64(v); } catch { return false; } if (token.byteLength !== 32 || b64(token) !== v) return false; const body = token.slice(0, 4 + 12); const sig = token.slice(body.byteLength); const exp = new DataView(body.buffer, body.byteOffset, body.byteLength).getUint32(0, false); if (exp + graceSec <= Math.floor(Date.now() / 1000)) return false; const want = await mac(boot, kind, body); let diff = sig.byteLength ^ want.byteLength; for (let i = 0; i < want.length; i++) diff |= sig[i] ^ want[i]; return diff === 0; }
const mkSess = async (boot, ttl = CFG.sessTtl) => mkToken(boot, 'session', Date.now() + ttl * 1000, rand(12));
const authBoot = async (v, boot) => v === boot || verify(v, boot, 'bootstrap');
const mkLease = token => ({ expires: new DataView(un64(token).buffer).getUint32(0) * 1000, active: new Set(), used: new Set(), deleted: false, });
const bearer = v => /^Bearer ([^\s]+)$/.exec(v || '')?.[1] ?? null;
const binary = req => req.headers.get('Content-Type')?.trim().toLowerCase() === 'application/octet-stream';
function hello(body) { if (body.byteLength !== 9 || body[0] !== 0x10 || body[1] !== 0 || body[2] !== 0 || body[3] !== 0 || new DataView(body.buffer, body.byteOffset, body.byteLength).getUint32(4, false) !== 1 || body[8] !== 1) { throw Error(); } }
const protos = req => (req.headers.get('Sec-WebSocket-Protocol') ?? '').split(',').map(v => v.trim()).filter(Boolean);
const mkLog = on => on ? (ev, f = {}) => console.log(JSON.stringify({ ev, t: new Date().toISOString(), ...f })) : () => {};
const num = (v, min, max, dflt) => { const s = String(v ?? '').trim(), n = Number(s); return s === '' || !Number.isFinite(n) || n < min || n > max ? dflt : Math.floor(n); };
const flag = v => /^(?:1|true|yes|on)$/i.test(String(v ?? '').trim());
const mkCfg = env => { const d1 = env.PANEL_DB || null; const secret = String(env.SECRET || '').trim(), boot = String(env.BOOT || '').trim(); if (!secret) throw Error(); if (!boot) throw Error(); return { secret, key: getKey(secret), boot, panel: panelPath(env.PANEL_PATH), d1, acct: env.CF_ANALYTICS_TOKEN && env.CF_ACCOUNT_ID && env.PANEL_SCRIPT ? { token: String(env.CF_ANALYTICS_TOKEN).trim(), account: String(env.CF_ACCOUNT_ID).trim(), script: String(env.PANEL_SCRIPT).trim() } : null, log: (on => (ev, f) => { note(ev); record(d1, ev, f); on(ev, f); })(mkLog(flag(env.DEBUG))), opt: { dnPack: num(env.DN_PACK, 1024, 1048576, CFG.dnPack), upPack: num(env.UP_PACK, 1024, 1048576, CFG.upPack), dnMs: num(env.DN_MS, 0, 1000, CFG.dnMs), bootTtl: num(env.BOOT_TTL, 10, 3600, CFG.bootTtl), sessTtl: num(env.SESSION_TTL, 30, 604800, CFG.sessTtl), upInflight: num(env.UP_INFLIGHT, 65536, 67108864, CFG.upInflight) }, }; };
const readSmall = async (req, max) => { const len = Number(req.headers.get('Content-Length')); if (Number.isFinite(len) && len > max) return null; const reader = req.body?.getReader?.(); if (!reader) { const b = new Uint8Array(await req.arrayBuffer()); return b.byteLength > max ? null : b; } const parts = []; let n = 0; for (;;) { const { done, value } = await reader.read(); if (done) break; const b = u8(value); n += b.byteLength; if (n > max) { reader.cancel().catch(() => {}); return null; } parts.push(b); } return cat(...parts); };
async function mkCap(secret, host) { const key = macKey( getKey(secret, true), `bridge:${String(secret).trim().toLowerCase()}`, ); const sig = await sign( key, txt.encode(`tdesktop-web-proxy-bridge-v1\n${hostOf(host)}`), ); return b64(sig); }
async function bridge(url, secret) { if (url.pathname !== '/' || url.search.length !== 51) return null; const cand = url.search.slice(8); if (url.search !== `?bridge=${cand}` || !/^[A-Za-z0-9_-]{43}$/.test(cand)) return null; const host = hostOf(ENV.PUBLIC_HOST ? String(ENV.PUBLIC_HOST).trim() : url.hostname); const want = await mkCap(secret, host); if (cand.length !== want.length) return null; let diff = 0; for (let i = 0; i < want.length; i++) diff |= cand.charCodeAt(i) ^ want.charCodeAt(i); return diff === 0 ? host : null; }
const sha = async v => new Uint8Array(await CRYPTO.subtle.digest('SHA-256', u8(v)));
function step(ctr, n) { let carry = n; for (let i = ctr.length - 1; i >= 0 && carry; i--) { const next = ctr[i] + (carry & 0xff); ctr[i] = next & 0xff; carry = Math.floor(carry / 256) + Math.floor(next / 256); } if (carry) throw Error(); }
const mkCtr = (key, ctr) => { let iv = dup(ctr), tail = nil; const ready = CRYPTO.subtle.importKey('raw', u8(key), { name: 'AES-CTR' }, false, ['encrypt']);
  const crypt = async (v) => { const b = u8(v); if (!b.byteLength) return new Uint8Array(0); const key = await ready; if (!tail.byteLength && !(b.byteLength % 16)) { const raw = new Uint8Array(await CRYPTO.subtle.encrypt( { name: 'AES-CTR', counter: iv.slice(), length: 128 }, key, b, )); step(iv, b.byteLength / 16); return raw; } if (b.byteLength <= tail.byteLength) { const out = new Uint8Array(b.byteLength); for (let i = 0; i < b.byteLength; i++) out[i] = b[i] ^ tail[i]; tail = tail.slice(b.byteLength); return out; } const skip = tail.byteLength ? 16 - tail.byteLength : 0; const ctr = iv.slice(); if (skip) { for (let i = ctr.length - 1; i >= 0; i--) if (ctr[i]--) break; } const end = skip + b.byteLength; const block = new Uint8Array(Math.ceil(end / 16) * 16); block.set(b, skip); const raw = new Uint8Array(await CRYPTO.subtle.encrypt( { name: 'AES-CTR', counter: ctr, length: 128 }, key, block, )); tail = raw.slice(end); step(iv, block.byteLength / 16 - (skip ? 1 : 0)); return raw.subarray(skip, end); }; return { crypt }; };
async function cipher(head, secret, reverse) { const mat = dup(u8(head).subarray(8, 56)); if (reverse) mat.reverse(); const key = secret.byteLength ? await sha(cat(mat.subarray(0, 32), secret)) : mat.subarray(0, 32); return mkCtr(key, mat.subarray(32, 48)); }
async function wireHead(head) { const ctr = await cipher(head, nil, false); const raw = await ctr.crypt(head); raw.set(u8(head).subarray(0, 56)); return { wire: raw, cipher: ctr }; }
const hosts = (dc, media) => [ `kws${dc}${media ? '-1' : ''}.web.telegram.org`, `kws${dc}${media ? '' : '-1'}.web.telegram.org`, ];
const DIAL = { ok: 0, msSum: 0, fail: {} };
async function dial({ target, media, signal, opt, log }) { for (const host of hosts(target + 1, media)) { if (signal?.aborted) throw Error(); const url = `wss://${host}/apiws`; let kws; const t0 = Date.now(); try { kws = mkWire(new WebSocket(url, 'binary'), 7500, signal, opt); await kws.ready; if (signal?.aborted) throw Error(); DIAL.ok++; DIAL.msSum += Date.now() - t0; log('dial', { host, ok: true, ms: Date.now() - t0 }); return kws; } catch (err) { kws?.close(); const w = kws ? String(kws.why || 'error') : 'error'; DIAL.fail[w] = (DIAL.fail[w] || 0) + 1; if (signal?.aborted) throw err; log('dial', { host, ok: false, why: w, ms: Date.now() - t0 }); } } throw Error(); }
const mkWire = (ws, ms, signal, opt = CFG) => { const q = [], wait = []; let h = 0, qBytes = 0, closed = false, dead = false, up = false, fault = null; let pWake = null, pNeed, openTimer, readyOk, readyBad, why = '';
  const ready = new Promise((ok, bad) => { readyOk = ok; readyBad = bad; });
  const onAbort = () => { why = 'abort'; end(Error()); close(); };
  const onOpen = () => { if (closed) return; if (ws.protocol !== 'binary') { why = 'protocol'; end(Error()); close(); return; } up = true; clearTimeout(openTimer); readyOk(api); };
  const onData = (v) => { if (closed) return; const b = v instanceof Uint8Array ? v : new Uint8Array(v); if (!b.byteLength) return; const waiter = wait.shift(); if (waiter) waiter.resolve(b); else { q.push(b); qBytes += b.byteLength; if (pWake && (qBytes >= pNeed || b.byteLength >= opt.dnPack)) pWake(); } };
  const end = (err = null) => { if (closed) return; closed = true; fault = err; clearTimeout(openTimer); signal?.removeEventListener('abort', onAbort); if (!up) readyBad(err || Error()); pWake?.(); for (const waiter of wait.splice(0)) err ? waiter.reject(err) : waiter.resolve(null); };
  const write = async (v) => { await ready; if (closed) throw fault || Error(); ws.send(u8(v)); };
  const take = async () => { await ready; if (h < q.length) { const msg = q[h]; q[h++] = null; qBytes -= msg.byteLength; trim(); return msg; } if (fault) throw fault; if (closed) return null; return new Promise((ok, bad) => wait.push({ resolve: ok, reject: bad })); };
  const pack = async () => { const first = await take(); if (dead) return null; if (!first || first.byteLength >= opt.dnPack) return first; if (!closed && qBytes < opt.dnPack - first.byteLength) { await new Promise(ok => { pNeed = opt.dnPack - first.byteLength; const timer = setTimeout(() => pWake?.(), opt.dnMs); pWake = () => { clearTimeout(timer); pWake = null; ok(); }; }); } if (dead) return null; let n = first.byteLength, end = h; while (end < q.length && n + q[end].byteLength <= opt.dnPack) { n += q[end++].byteLength; } if (end === h) return first; const b = new Uint8Array(n); b.set(first); let o = first.byteLength; while (h < end) { const part = q[h]; q[h++] = null; b.set(part, o); o += part.byteLength; qBytes -= part.byteLength; } trim(); return b; };
  const trim = () => { if (h === q.length) { q.length = 0; h = 0; } else if (h >= 256 && h * 2 >= q.length) { q.splice(0, h); h = 0; } };
  const close = () => { if (dead) return; dead = true; if (!closed) end(); q.length = h = qBytes = 0; try { ws.close(1000); } catch {} };
  const api = { ready, write, readPack: pack, close, get closed() { return closed; }, get why() { return why; } };
  ws.binaryType = 'arraybuffer'; ws.addEventListener('open', onOpen);
  ws.addEventListener('message', e => onData(e.data)); ws.addEventListener('error', () => { why = why || 'error'; end(Error()); });
  ws.addEventListener('close', e => { if (!closed) why = 'closed' + (e?.code ?? ''); end( e?.code && e.code !== 1000 ? Error() : null, ); });
  openTimer = setTimeout(() => { why = 'timeout'; end(Error()); close(); }, ms);
  signal?.addEventListener('abort', onAbort, { once: true }); if (signal?.aborted) onAbort(); return api; };
const mkPkt = mode => { let tail = nil;
  const push = (v) => { const b = u8(v); if (b.byteLength) tail = tail.byteLength ? cat(tail, b) : b; const pkts = []; let o = 0; for (;;) { const avail = tail.byteLength - o; let hLen; let pLen; if (mode === 0xef) { if (avail < 1) break; let words = tail[o] & 0x7f; if (words === 0x7f) { if (avail < 4) break; words = tail[o + 1] | (tail[o + 2] << 8) | (tail[o + 3] << 16); hLen = 4; } else hLen = 1; pLen = words * 4; } else { if (avail < 4) break; pLen = new DataView( tail.buffer, tail.byteOffset + o, 4, ).getUint32(0, true) & 0x7fffffff; hLen = 4; } if (!pLen || pLen > 8 * 1024 * 1024) throw Error(); const total = hLen + pLen; if (avail < total) break; pkts.push(tail.subarray(o, o + total)); o += total; } if (o) tail = o === tail.byteLength ? nil : tail.slice(o); if (tail.byteLength > 8 * 1024 * 1024 + 4) throw Error(); return pkts; }; const clear = () => { tail = nil; }; return { push, clear }; };
const mkStream = ({ secret, emit, onClose, opt = CFG, log = () => {}, stat = null }) => { let hdr = nil, cIn = null, cOut = null, kIn = null, kOut = null, peer = null, pkt = null; let init = false, closed = false, chain = Promise.resolve(); const ac = new AbortController(), uq = new Set();
  const push = (v) => { if (closed) return Promise.reject(Error()); const job = { bytes: u8(v) }; uq.add(job); chain = chain.then(async () => { if (closed) throw Error(); if (!job.bytes) return job.result; const jobs = [job]; let n = job.bytes.byteLength; for (const next of uq) { if (next === job) continue; if (n >= opt.upPack || n + next.bytes.byteLength > opt.upPack) break; n += next.bytes.byteLength; jobs.push(next); } const b = jobs.length === 1 ? job.bytes : cat(...jobs.map(x => x.bytes)); for (const item of jobs) { uq.delete(item); item.bytes = null; } const out = await feed(b); for (const item of jobs) item.result = out; return out; }); return chain; };
  const feed = async (b) => { if (closed) throw Error(); if (init && peer.closed) return false; if (!b.byteLength) return; if (!init) { const need = 64 - hdr.byteLength; if (b.byteLength < need) { hdr = cat(hdr, b); return; } hdr = cat(hdr, b.subarray(0, need)); await start(); const rest = b.subarray(need); if (rest.byteLength) return write(rest); return; } return write(b); };
  const start = async () => { const raw = hdr; const cr = await cipher(raw, secret, false); const plain = await cr.crypt(raw); if (closed) return; const info = headOf(plain); if (stat) { stat.dc = info.target + 1; stat.media = info.media; } const head = mkHead(info.mode, info.target, info.media); const [cw, out, kr] = await Promise.all([ cipher(raw, secret, true), wireHead(head), cipher(head, nil, true), ]); if (closed) return; let kws; try { kws = await dial({ target: info.target, media: info.media, signal: ac.signal, opt, log }); } catch (err) { log('dial_fail', { dc: info.target + 1, media: info.media }); throw err; } if (closed) { kws.close(); return; } peer = kws; cIn = cr; cOut = cw; kOut = out.cipher; kIn = kr; pkt = mkPkt(info.mode); await kws.write(out.wire); if (closed) return; hdr = nil; init = true; pump().catch(() => close()); };
  const write = async (raw) => { if (closed || peer.closed) return false; const plain = await cIn.crypt(raw); if (closed || peer.closed) return false; const pkts = pkt.push(plain); for (let start = 0; start < pkts.length;) { let end = start + 1, n = pkts[start].byteLength; while (end < pkts.length && n + pkts[end].byteLength <= opt.upPack) { n += pkts[end++].byteLength; } const first = pkts[start]; const b = end === start + 1 ? first : new Uint8Array(first.buffer, first.byteOffset, n); if (closed || peer.closed) return false; const wire = await kOut.crypt(b); for (let o = 0; start < end; start++) { if (closed || peer.closed) return false; const n = pkts[start].byteLength; try { await peer.write(wire.subarray(o, o + n)); } catch (err) { if (closed || peer.closed) return false; throw err; } STATS.up += n; if (stat) stat.up += n; o += n; } } };
  const pump = async () => { while (!closed) { const b = await peer.readPack(); if (closed) return; if (!b) { log('upstream_closed', {}); return close(); } const plain = await kIn.crypt(b); if (closed) return; const raw = await cOut.crypt(plain); if (closed) return; await emit(raw); STATS.dn += b.byteLength; if (stat) stat.dn += b.byteLength; } };
  const close = () => { if (closed) return; closed = true; ac.abort(); try { peer?.close(); } catch {} for (const job of uq) job.bytes = null; uq.clear(); hdr = nil; pkt?.clear(); cIn = cOut = kIn = kOut = peer = null; try { onClose(); } catch {} }; return { push, close }; };
const mkSession = ({ secret, sid, onClose, lease, opt = CFG, log = () => {} }) => { let sock = null, closed = false, tx = Promise.resolve(), cur = null, live = null;
  const attach = (ws) => { if (sock || closed) throw Error(); sock = ws; ws.accept({ allowHalfOpen: true }); ws.binaryType = 'arraybuffer'; live = { sid, since: Date.now(), up: 0, dn: 0, dc: 0, media: false }; STATS.live.add(live); shareKick(); log('lane_open', { sid }); ws.addEventListener('message', e => { if (closed) return; try { onData(e.data); } catch { close(1008); } }); ws.addEventListener('close', () => close()); ws.addEventListener('error', () => close()); };
  const onData = (v) => { if (closed) return; if (lease?.deleted) { return close(1000); } if (typeof v === 'string') throw Error(); const b = v instanceof Uint8Array ? v : new Uint8Array(v); if (!b.byteLength || b.byteLength > 2 * 1024 * 1024) { throw Error(); } for (const frame of frames(b)) { if (closed) return; const delta = check(frame); if (frame.sid !== sid) throw Error(); if (!cur && frame.type !== 1) throw Error(); if (frame.type !== 1 && cur?.closed) continue; if (frame.type === 1) open(); else if (frame.type === 2) write(frame.payload); else if (frame.type === 4) grant(delta); else if (frame.type === 3) end(false); else throw Error(); } };
  const send = (type, data = nil) => { const out = enc(type, sid, data); const st = type === 2 || type === 4 ? cur : null; tx = tx.then(() => { if (closed) throw Error(); if ((type === 2 || type === 4) && (!st || st.closed)) return; sock.send(out); }); return tx; };
  const open = () => { if (closed) return; if (cur) throw Error(); const st = { in: 4 * 1024 * 1024, out: 4 * 1024 * 1024, wake: null, closed: false, proxy: null, pItems: 0, }; st.proxy = mkStream({ secret, opt, log, stat: live, emit: b => emitDn(st, b), onClose: () => { if (!closed && !st.closed) end(true); }, }); cur = st; };
  const write = (data) => { if (closed || cur?.closed) return; const st = cur; if (!st || st.closed) throw Error(); const n = data.byteLength; if (n > st.in || inflight + n > opt.upInflight) { log('credit_exceeded', { sid, n, inflight }); throw Error(); } if (st.pItems >= 16384) { throw Error(); } st.in -= n; inflight += n; const done = () => { inflight -= n; }; st.pItems++; st.proxy.push(data).then(accepted => { done(); freeUp(st); if (closed || st.closed || accepted === false) return; st.in += n; const delta = new Uint8Array(4); new DataView(delta.buffer).setUint32(0, n); send(4, delta).catch(() => close()); }, () => { done(); freeUp(st); if (!closed && !st.closed) st.proxy.close(); }).catch(() => close()); };
  const freeUp = (st) => { if (st.closed) return; st.pItems--; };
  const emitDn = async (st, b) => { for (let o = 0; o < b.byteLength; ) { while (!closed && !st.closed && st.out === 0) { await new Promise(ok => { st.wake = ok; }); } if (closed || st.closed) throw Error(); const n = Math.min(64 * 1024, b.byteLength - o, st.out); st.out -= n; await send(2, b.subarray(o, o + n)); o += n; } };
  const grant = (n) => { if (closed || cur?.closed) return; const st = cur; if (!st || st.closed) throw Error(); st.out = Math.min(0xffffffff, st.out + n); wake(st); };
  const stop = (st) => { st.closed = true; st.pItems = 0; wake(st); st.proxy.close(); };
  const end = (notify) => { if (closed || cur?.closed) return; const st = cur; if (!st) throw Error(); stop(st); if (notify) send(3).then(() => close(), () => close()); else close(); };
  const close = (code = 1000, reason = '') => { if (closed) return; closed = true; log('lane_close', { sid, code, ms: live ? Date.now() - live.since : 0, up: live ? live.up : 0, dn: live ? live.dn : 0, dc: live ? live.dc : 0, media: live ? live.media : false }); STATS.live.delete(live); shareKick(); live = null; if (cur) stop(cur); cur = null; try { sock?.close(code, reason); } catch {} onClose?.(); onClose = null; }; return { attach, close }; };
function mkPage(host, boot, ttlMs) { const nonce = b64(rand(18));
  const body = `<script nonce="__NONCE__">
(()=>{'use strict'; const origin=__ORIGIN__,boot=__BOOTSTRAP__,ttl=__SESS_TTL_MS__;
const aNonce=/^#android=([A-Za-z0-9_-]{43})$/.exec(location.hash)?.[1]??''; history.replaceState(null,'',location.pathname);
let init=false,closed=false,port=null,token='',started=false,delSent=false,renewBusy=null,timer=0; let qBytes=0,qItems=0;
const lanes=new Map(),used=new Set(),qMax=33554432,iMax=16384,msgMax=2097152; const laneMax=8388608,laneItems=1024;
const state=st=>port&&!closed&&port.postMessage({t:'status',state:st});
const opts=(method,token,body,keepalive)=>({ method,body,keepalive:!!keepalive,mode:'same-origin',credentials:'omit',cache:'no-store',redirect:'error',referrerPolicy:'no-referrer', headers:{...(token&&{Authorization:'Bearer '+token}),...(body&&{'Content-Type':'application/octet-stream'})} });
function check(v){ if(!(v instanceof ArrayBuffer)||!v.byteLength||v.byteLength>msgMax)throw Error(); const view=new DataView(v);let o=0,frames=0; while(o<v.byteLength){ if(v.byteLength-o<8||frames++>=4096)throw Error(); const type=view.getUint8(o),n=view.getUint32(o+4),end=o+8+n; if(n>1048576||end>v.byteLength||(type===2&&!n))throw Error(); o=end; } return v; }
function split(v){ check(v);const view=new DataView(v),out=[];let o=0; while(o<v.byteLength){ const end=o+8+view.getUint32(o+4); out.push(o===0&&end===v.byteLength?v:v.slice(o,end));o=end; } return out; }
function sid(v){const b=new Uint8Array(v);return (b[1]<<16)|(b[2]<<8)|b[3];}
function hold(lane,v){ let buffered=0;for(const {ws} of lanes.values())buffered+=ws?.bufferedAmount??0; const own=lane.ws?.bufferedAmount??0; if(qBytes+buffered>qMax-v.byteLength||qItems>=iMax ||lane.bytes+own>laneMax-v.byteLength||lane.items>=laneItems)return false; qBytes+=v.byteLength;qItems++;lane.bytes+=v.byteLength;lane.items++;return true; }
function free(lane,v){qBytes-=v.byteLength;qItems--;lane.bytes-=v.byteLength;lane.items--;}
function fail(){ if(closed)return;state('failed');port?.postMessage({t:'close'});close(true); }
function drop(){ if(delSent||!token)return;delSent=true; fetch(origin+'/api/v1/session',opts('DELETE',token,null,true)).catch(()=>{}); }
function hello(){const b=new ArrayBuffer(9),v=new Uint8Array(b);v[0]=0x10;new DataView(b).setUint32(4,1,false);v[8]=1;return b;}
function renew(){ if(closed||!token)return Promise.resolve(); if(renewBusy)return renewBusy; return renewBusy=(async()=>{ try{ const res=await fetch(origin+'/api/v1/session',opts('POST',token,hello())); if(res.status!==200)throw Error(); const next=res.headers.get('X-Session-Token')??''; await res.arrayBuffer(); if(!next)throw Error(); token=next; }catch{} finally{renewBusy=null;} })(); }
function tick(){ if(closed)return; renew().finally(()=>{ if(closed)return; clearTimeout(timer); timer=setTimeout(tick,Math.max(20000,ttl/3)); }); }
function pump(lane){ const ws=lane.ws; if(closed||lane.done||!ws||ws.readyState!==WebSocket.OPEN||!lane.pending.length)return; if(ws.bufferedAmount>=msgMax){lane.timer ||= setTimeout(()=>{lane.timer=0;pump(lane);},10);return;} try{ const v=lane.pending.shift();ws.send(v);free(lane,v); port.postMessage({t:'traffic',up:v.byteLength,down:0}); if(lane.pending.length)queueMicrotask(()=>pump(lane)); }catch{fail();} }
function push(v){ try{for(const frame of split(v))pushLane(frame);} catch{fail();} }
function end(lane,notify){ if(lane.done)return;lane.done=true;if(lane.timer)clearTimeout(lane.timer); qBytes-=lane.bytes;qItems-=lane.items;lane.bytes=lane.items=0;lane.pending.length=0;lanes.delete(lane.id); try{lane.ws?.close();}catch{} if(notify&&port&&!closed){const frame=new ArrayBuffer(8),b=new Uint8Array(frame);b[0]=3;b[1]=lane.id>>>16;b[2]=lane.id>>>8;b[3]=lane.id;port.postMessage(frame,[frame]);} }
function open(lane){ const target=origin.replace(/^https:/,'wss:')+'/api/v1/ws'; const ws=lane.ws=new WebSocket(target,'tproxy-lane-v1.'+token+'.'+lane.id);ws.binaryType='arraybuffer'; ws.onopen=()=>{if(closed||lane.done){ws.close();return;}lane.opened=true;state('connected');pump(lane);}; ws.onmessage=e=>{ if(closed||lane.done)return; try{ const frames=split(e.data); if(frames.some(frame=>sid(frame)!==lane.id))throw Error(); const ended=frames.some(frame=>new Uint8Array(frame)[0]===3); if(ended)lane.rClosed=true; port.postMessage({t:'traffic',up:0,down:e.data.byteLength});port.postMessage(e.data,[e.data]);state('connected'); if(ended)end(lane,false); }catch{fail();} }; ws.onerror=()=>{}; ws.onclose=()=>{if(closed||lane.done)return;if(!lane.opened){renew().finally(()=>end(lane,true));return;}end(lane,!lane.lClosed&&!lane.rClosed);}; }
function pushLane(v){ const id=sid(v),type=new Uint8Array(v)[0];let lane=lanes.get(id); if(!id)throw Error(); if(!lane&&(type===2||type===3||type===4))return; if(!lane){ if(type!==1||used.has(id)||lanes.size>=128||used.size>=4096)throw Error(); used.add(id);lane={id,ws:null,pending:[],bytes:0,items:0,timer:0,opened:false,done:false,lClosed:false,rClosed:false};lanes.set(id,lane); } if(lane.lClosed)return; if(type===3&&!lane.opened){end(lane,false);return;} if(!hold(lane,v))throw Error(); lane.pending.push(v);if(type===3)lane.lClosed=true; if(token){if(!lane.ws)open(lane);else pump(lane);} }
async function create(first){ try{ state('connecting'); const res=await fetch(origin+'/api/v1/session',opts('POST',boot,first)); if(res.status!==200||res.headers.get('X-Carrier-Mode')!=='websocket-lanes')throw Error(); token=res.headers.get('X-Session-Token')??''; if(!token)throw Error(); clearTimeout(timer); timer=setTimeout(tick,Math.max(20000,ttl/3)); const welcome=await res.arrayBuffer();check(welcome); if(closed){drop();return;} port.postMessage(welcome,[welcome]);state('connected'); for(const lane of lanes.values())if(!lane.ws)open(lane); }catch{fail();} }
function close(notify){ if(closed)return;closed=true;clearTimeout(timer); for(const lane of [...lanes.values()])end(lane,false);used.clear(); if(notify)drop(); port?.close(); }
function start(next){ init=true;port=next; port.onmessage=msg=>{ const data=msg.data; if(data instanceof ArrayBuffer){ if(!started){ try{check(data);}catch{fail();return;} started=true;create(data); }else push(data); }else if(data&&data.t==='close')close(true); }; port.start();state('connecting'); }
addEventListener('message',e=>{ if(init||e.source!==parent||e.data===null||typeof e.data!=='object')return; const keys=Object.keys(e.data).sort(); if(keys.length!==2||keys[0]!=='t'||keys[1]!=='v'||e.data.t!=='tproxy-init'||e.data.v!==1||e.ports.length!==1)return; let src;try{src=new URL(e.origin);}catch{return;} if(src.protocol!=='http:'||src.hostname!=='127.0.0.1'||!src.port||src.origin!==e.origin)return; start(e.ports[0]); }); const android=globalThis.TelegramWebProxy;
if(!init&&aNonce&&android&&typeof android.postMessage==='function'){ const aPort={onmessage:null,start(){},close(){android.onmessage=null;},postMessage(v){ if(v instanceof ArrayBuffer){for(const frame of split(v))android.postMessage(frame);} else android.postMessage(JSON.stringify(v)); }}; android.onmessage=e=>{ let data=e.data;if(typeof data==='string'){try{data=JSON.parse(data);}catch{return;}} aPort.onmessage?.({data}); }; start(aPort);android.postMessage(JSON.stringify({t:'tproxy-android-init',v:1,nonce:aNonce})); } addEventListener('pagehide',()=>close(true),{once:true}); })();
</script>`.replaceAll('__NONCE__', nonce).replace('__ORIGIN__', JSON.stringify(`https://${host}`))
    .replace('__BOOTSTRAP__', JSON.stringify(String(boot))).replace('__SESS_TTL_MS__', String(Math.max(90000, Number(ttlMs) || 300000)));
  const csp = [ "default-src 'none'", "base-uri 'none'", "child-src 'none'", `connect-src 'self' wss://${host}`, "font-src 'none'", "form-action 'none'", 'frame-ancestors http://127.0.0.1:*', "frame-src 'none'", "img-src 'none'", "manifest-src 'none'", "media-src 'none'", "object-src 'none'", `script-src 'nonce-${nonce}'`, "style-src 'none'", "worker-src 'none'", 'sandbox allow-same-origin allow-scripts', ].join('; '); return { body, csp }; }
const panelPath = v => { const s = String(v || '').trim().replace(/^\/+|\/+$/g, '').toLowerCase(); return /^[a-z0-9][a-z0-9_-]{3,63}$/.test(s) ? s : ''; };
const statsJson = () => { const now = Date.now(); return { ok: true, version: VERSION, since: STATS.since, last: STATS.last, active: { sessions: [...leases.values()].filter(v => v.active.size).length, lanes: STATS.live.size, inflight }, traffic: { up: STATS.up, dn: STATS.dn }, leases: leases.size, events: STATS.events, dial: { ok: DIAL.ok, msSum: DIAL.msSum, fail: { ...DIAL.fail } }, lanes: [...STATS.live].map(l => ({ sid: l.sid, dc: l.dc, media: l.media, up: l.up, dn: l.dn, ageMs: now - l.since })) }; };

// One real MTProto handshake (req_pq_multi -> resPQ) from this instance to Telegram DC1, same dial/obfuscation path as the lanes.
let lastTest = 0;
async function selfTest({ opt = CFG }, deps = {}) {
  if (Date.now() - lastTest < 3000) return { ok: null, error: 'too_fast' };
  lastTest = Date.now(); const t0 = Date.now(); let out;
  for (let attempt = 1; attempt <= 2; attempt++) { out = await handshake({ opt }, deps, t0); out.attempts = attempt; if (out.ok) break; }
  return out;
}
async function handshake({ opt = CFG }, deps, t0) {
  const ac = new AbortController(); let kws = null;
  try {
    const head = mkHead(0xef, 0, false);
    // Same key derivation as the production lane: the Worker -> Telegram leg derives its keys from the fresh head alone
    // (no proxy secret). The head and the first packet share one keystream, so keep encrypting with the same cipher.
    const [cr, cd] = await Promise.all([cipher(head, nil, false), cipher(head, nil, true)]);
    const wire = await cr.crypt(head); wire.set(head.subarray(0, 56));
    kws = await (deps.dial || dial)({ target: 0, media: false, signal: ac.signal, opt, log: () => {} });
    const nonce = rand(16), pkt = new Uint8Array(40), v = new DataView(pkt.buffer);
    v.setBigUint64(8, (BigInt(Math.floor(Date.now() / 1000)) << 32n) | 0x40000003n, true);
    v.setUint32(16, 20, true); v.setUint32(20, 0xbe7e8ef1, true); pkt.set(nonce, 24);
    const timer = setTimeout(() => ac.abort(), 8000); let b;
    try { await kws.write(wire); await kws.write(await cr.crypt(cat(new Uint8Array([10]), pkt))); b = await kws.readPack(); } finally { clearTimeout(timer); }
    if (!b?.byteLength) return { ok: false, ms: Date.now() - t0, dc: 1, error: 'no_reply' };
    const plain = new Uint8Array(await cd.crypt(b)), n = plain.byteLength ? (plain[0] & 0x7f) * 4 : 0;
    const ok = plain.byteLength >= 1 + n && n >= 40 && new DataView(plain.buffer, plain.byteOffset + 21, 4).getUint32(0, true) === 0x05162463 && plain.subarray(25, 41).every((x, i) => x === nonce[i]);
    return { ok, ms: Date.now() - t0, dc: 1, bytes: plain.byteLength };
  } catch (err) { return { ok: false, ms: Date.now() - t0, dc: 1, error: String((err && err.message) || err).slice(0, 120) }; }
  finally { try { kws?.close(); } catch {} }
}

// Account-wide numbers from the Cloudflare GraphQL analytics API (read-only token in CF_ANALYTICS_TOKEN).
// The in-isolate counters above only see one of several isolates; this is the whole-site view.
const acctCache = { at: 0, data: null };
async function accountStats(cfg, deps = {}) {
  if (!cfg?.token || !cfg.account || !cfg.script) return { ok: false, error: 'not_configured' };
  const now = deps.now ? deps.now() : Date.now();
  if (acctCache.data && now - acctCache.at < 20000) return acctCache.data;
  const iso = t => new Date(t).toISOString().slice(0, 19) + 'Z';
  const day = Math.floor((now + 28800000) / 86400000) * 86400000 - 28800000; // Beijing-time midnight
  const query = `query($a:String!,$n:String!){viewer{accounts(filter:{accountTag:$a}){` +
    `hour:workersInvocationsAdaptive(limit:10000,filter:{scriptName:$n,datetime_geq:"${iso(now - 3600000)}",datetime_leq:"${iso(now + 60000)}"}){sum{requests errors subrequests}dimensions{datetimeMinute status}}` +
    `days:workersInvocationsAdaptive(limit:100,filter:{scriptName:$n,datetime_geq:"${iso(day - 86400000)}",datetime_leq:"${iso(now + 60000)}"}){sum{requests errors subrequests}dimensions{date}}}}}`;
  try {
    const res = await (deps.fetch || fetch)('https://api.cloudflare.com/client/v4/graphql', { method: 'POST', headers: { Authorization: `Bearer ${cfg.token}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ query, variables: { a: cfg.account, n: cfg.script } }), signal: AbortSignal.timeout(8000) });
    const j = await res.json(), acc = j?.data?.viewer?.accounts?.[0];
    if (j?.errors?.length || !acc) throw Error();
    const sum = rows => rows.reduce((o, r) => { o.requests += r.sum.requests; o.errors += r.sum.errors; o.subrequests += r.sum.subrequests; return o; }, { requests: 0, errors: 0, subrequests: 0 });
    const hour = acc.hour || [], byStatus = {}, perMin = new Map();
    for (const r of hour) {
      byStatus[r.dimensions.status] = (byStatus[r.dimensions.status] || 0) + r.sum.requests;
      const ms = String(r.dimensions.datetimeMinute); const t = Date.parse(ms.endsWith('Z') ? ms : ms + 'Z'), b = perMin.get(t) || perMin.set(t, { t, requests: 0, errors: 0 }).get(t);
      b.requests += r.sum.requests; b.errors += r.sum.errors;
    }
    const buckets = [], start = Math.floor(now / 300000) * 300000 - 55 * 60000; // 12 five-minute buckets ending at the current one
    for (let t = start; t < start + 3600000; t += 300000) buckets.push({ t, requests: [...perMin.values()].filter(b => b.t >= t && b.t < t + 300000).reduce((s, b) => s + b.requests, 0), errors: [...perMin.values()].filter(b => b.t >= t && b.t < t + 300000).reduce((s, b) => s + b.errors, 0) });
    const dateOf = t => new Date(t + 28800000).toISOString().slice(0, 10), pick = d => sum((acc.days || []).filter(r => r.dimensions.date === d));
    const data = { ok: true, generatedAt: now, lastHour: { ...sum(hour), byStatus }, today: pick(dateOf(now)), yesterday: pick(dateOf(now - 86400000)), buckets };
    acctCache.at = now; acctCache.data = data; return data;
  } catch { return { ok: false, error: 'unavailable' }; }
}

async function panelRoute(req, cfg) {
  const { pathname } = new URL(req.url), { method } = req, path = pathname.replace(/\/+$/, ''), base = `/${cfg.panel}`;
  const hdr = { 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff', 'X-Frame-Options': 'DENY' };
  const json = (v, status = 200) => new Response(JSON.stringify(v), { status, headers: { ...hdr, 'Content-Type': 'application/json; charset=utf-8' } });
  if (path === `${base}/selftest` ? method !== 'POST' : method !== 'GET') return json({ ok: false, error: 'method' }, 405);
  if (path === base) {
    const nonce = b64(rand(18));
    return new Response(mkPanel().replaceAll('__NONCE__', nonce), { headers: { ...hdr, 'Content-Type': 'text/html; charset=utf-8', 'Content-Security-Policy': `default-src 'none'; script-src 'nonce-${nonce}'; style-src 'nonce-${nonce}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'` } });
  }
  if (path === `${base}/stats`) return json(await sharedStats(cfg));
  if (path === `${base}/account`) return json(await accountStats(cfg.acct));
  return json(await selfTest({ opt: cfg.opt }));
}

function mkPanel() {
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>TGProxy</title>
<style nonce="__NONCE__">
body{margin:0;background:#0b0e14;color:#d6dbe3;font:14px/1.5 system-ui,"PingFang SC","Microsoft YaHei",sans-serif}main{max-width:880px;margin:0 auto;padding:22px 16px 48px}
h1{font-size:18px;margin:0}h2{font-size:14px;margin:24px 0 8px;color:#aab3c2}.ver{color:#5b6472;font-weight:400;font-size:12px;margin-left:8px}.sub{color:#8a93a3;font-size:12px;margin-top:4px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:10px;margin-top:16px}.card{background:#121721;border:1px solid #1f2735;border-radius:8px;padding:12px 14px}
.cards.four{grid-template-columns:repeat(auto-fit,minmax(165px,1fr))}.card b{display:block;font-size:22px;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.card small{color:#8a93a3}.ok{color:#3ecf8e}.bad{color:#ff6b6b}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}.scroll{overflow-x:auto}th,td{text-align:left;padding:6px 8px;border-bottom:1px solid #1f2735};white-space:nowrapth{color:#8a93a3;font-weight:500;font-size:12px}
.empty{color:#5b6472}p{margin:6px 0}.hint{color:#8a93a3;font-size:12px}.evline{color:#ffb4a8;font-size:13px;line-height:1.7}.chart{display:flex;align-items:flex-end;gap:6px;height:84px;margin:14px 0 2px}.chart .col{flex:1;display:flex;flex-direction:column;justify-content:flex-end;align-items:center;gap:4px;height:100%;min-width:0}.chart i{display:block;width:100%;min-height:2px;background:#2b6cf6;border-radius:3px 3px 0 0}.chart i.err{background:#ff6b6b}.chart small{color:#5b6472;font-size:10px}@media (max-width:520px){.chart small{font-size:9px}.chart .col:nth-child(even) small{visibility:hidden}}
button{background:#2b6cf6;color:#fff;border:0;border-radius:6px;padding:8px 14px;font-size:14px;cursor:pointer}button:disabled{opacity:.6}
pre{background:#121721;border:1px solid #1f2735;border-radius:8px;padding:10px 12px;white-space:pre-wrap;overflow-wrap:anywhere;min-height:20px;font-size:12px;margin:8px 0 0}
dl{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:0 20px;margin:0}dl div{display:flex;justify-content:space-between;gap:12px;border-bottom:1px solid #1f2735;padding:4px 0}dt{color:#8a93a3}dd{margin:0}
footer{color:#5b6472;font-size:12px;margin-top:28px;border-top:1px solid #1f2735;padding-top:12px}
</style></head><body><main>
<h1>TGProxy 状态面板<span class="ver" id="ver"></span></h1><div class="sub" id="sub">加载中…</div>
<div class="cards">
<div class="card"><b id="st">–</b><small>服务状态</small></div>
<div class="card"><b id="se">–</b><small>活跃会话</small></div>
<div class="card"><b id="la">–</b><small>活跃连接</small></div>
<div class="card"><b id="tr">–</b><small>累计流量（上行 / 下行）</small></div>
<div class="card"><b id="fl">–</b><small>等待发往 Telegram 的数据</small></div>
<div class="card"><b id="rq">–</b><small>处理过的请求</small></div>
</div>
<h2>当前连接</h2><div class="scroll"><table><thead><tr><th>实例</th><th>Telegram 机房</th><th>类型</th><th>上行</th><th>下行</th><th>已持续</th></tr></thead><tbody id="rows"></tbody></table></div><p class="empty" id="none">当前没有活动连接</p>
<h2>最近的异常</h2><p class="hint">最近 6 小时内记录的失败事件：连 Telegram 失败及原因、流量额度超限、被 Telegram 断开、异常关闭的连接。正常的连接开关不记录。</p><div id="evs" class="hint">加载中…</div>
<h2>线路自检</h2><p class="hint">从本实例向 Telegram 发起一次真实的握手请求，验证「Worker → Telegram」这一段是否通畅。打开页面时自动执行一次。</p><button id="test" type="button">重新自检</button><pre id="out">等待自检…</pre>
<h2>全站统计</h2><p class="hint">来自 Cloudflare 的全站汇总，约延迟 1–2 分钟刷新。上面的「当前连接」和「累计流量」只汇总最近有活动的运行实例，要看整体用量请看这一段。</p><div id="acct" class="hint">加载中…</div>
<h2>事件计数</h2><p class="hint">最近有活动的运行实例的事件次数，完全没有流量时归零属于正常现象。</p><dl id="events"></dl>
<footer><div>数据每 5 秒刷新一次。</div><div>Cloudflare 在多个机房各有一个运行实例。「当前连接」和「累计流量」汇总的是最近 90 秒内有活动的那些实例，一个实例停止活动 90 秒后它的数字就不再计入，所以流量会回落、完全没有流量时显示 0，都属于正常现象。</div></footer>
</main>
<script nonce="__NONCE__">
(() => {
  const base = location.pathname.replace(/[/]+$/, ''), $ = id => document.getElementById(id);
  const kb = n => { if (!n) return '0 B'; const u = ['B', 'KB', 'MB', 'GB', 'TB']; let i = 0; while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; } return n.toFixed(i ? 1 : 0) + ' ' + u[i]; };
  const dur = ms => { const s = Math.max(0, Math.floor(ms / 1000)); if (s < 60) return s + ' 秒'; if (s < 3600) return Math.floor(s / 60) + ' 分钟'; return Math.floor(s / 3600) + ' 小时 ' + Math.floor(s % 3600 / 60) + ' 分'; };
  const ago = d => d ? dur(Date.now() - d) + '前' : '尚无';
  const LABEL = { lane_open: '连接建立', lane_close: '连接关闭', dial: '拨号 Telegram 成功', dial_fail: '拨号 Telegram 失败', upstream_closed: 'Telegram 侧断开', credit_exceeded: '超出流量额度', session_create: '会话建立 / 续期', session_delete: '会话注销', session_denied: '鉴权被拒', http_101: '连接请求', http_200: 'HTTP 200', http_404: 'HTTP 404', http_409: 'HTTP 409', http_500: 'HTTP 500' };
  const cell = (row, text) => { const td = document.createElement('td'); td.textContent = text; row.appendChild(td); };
  async function load() {
    try { render(await (await fetch(base + '/stats', { cache: 'no-store' })).json()); } catch (err) { $('st').textContent = '读取失败'; $('st').className = 'bad'; }
  }
  function render(d) {
    if (!d.ok) throw Error();
    $('ver').textContent = 'v' + d.version; $('sub').textContent = (d.shared === 'on' ? '汇总自最近 90 秒内有活动的 ' + d.instances + ' 个运行实例' : d.shared === 'error' ? '跨实例汇总暂不可用，以下只统计当前运行实例' : '只统计当前运行实例') + ' · 最近活动 ' + ago(d.last);
    $('st').textContent = '正常'; $('st').className = 'ok'; $('se').textContent = d.active.sessions; $('la').textContent = d.active.lanes;
    $('tr').textContent = kb(d.traffic.up) + ' / ' + kb(d.traffic.dn); $('fl').textContent = kb(d.active.inflight);
    const total = Object.entries(d.events).filter(([k]) => k.startsWith('http_')).reduce((s, [, n]) => s + n, 0); $('rq').textContent = total;
    const rows = $('rows'); rows.textContent = '';
    d.lanes.forEach((l, i) => { const tr = document.createElement('tr'); cell(tr, '#' + (l.i || 1)); cell(tr, l.dc ? 'DC' + l.dc : '识别中'); cell(tr, l.media ? '媒体' : '普通'); cell(tr, kb(l.up)); cell(tr, kb(l.dn)); cell(tr, dur(l.ageMs)); rows.appendChild(tr); });
    $('none').textContent = d.active.lanes ? '' : '当前没有活动连接';
    const WHY = { timeout: '超时（7.5 秒内没连上）', error: '连接出错', abort: '客户端已离开', closed1000: '刚连上就被对方关闭' };
    const EV = { dial: '连 Telegram 失败', dial_fail: 'Telegram 的两个入口都连不上', credit_exceeded: '流量额度超限，连接被关闭', upstream_closed: 'Telegram 断开了连接', lane_close: '连接异常关闭', session_denied: '会话被拒绝' };
    const box = $('evs'); box.textContent = '';
    if (!d.recent) { box.textContent = '未启用记录（没有配置 D1）'; } else if (!d.recent.length) { box.textContent = '最近 6 小时没有失败事件'; } else {
      for (const e of d.recent.slice(0, 12)) { const line = document.createElement('div'); line.className = 'evline'; const dt = new Date(e.t); const hh = n => String(n).padStart(2, '0');
        const detail = e.ev === 'dial' ? (e.host || '') + '：' + (WHY[e.why] || e.why || '未知') + (e.ms ? '，等了 ' + e.ms + ' 毫秒' : '') : e.ev === 'dial_fail' ? '机房 DC' + e.dc + (e.media ? '（媒体）' : '') : e.ev === 'credit_exceeded' ? '单次 ' + e.n + ' 字节' : e.ev === 'lane_close' ? (e.ms !== undefined && e.ms < 15000 ? '机房 DC' + e.dc + (e.media ? '（媒体）' : '') + '，建立后 ' + (e.ms / 1000).toFixed(1) + ' 秒就断开，收到 ' + e.up + ' 字节、发回 ' + e.dn + ' 字节，' : '') + '关闭码 ' + e.code + ({ 1006: '（连接意外中断）', 1008: '（数据不合规或超出限制）', 1009: '（数据过大）', 1011: '（程序内部出错）', 1013: '（服务端繁忙，稍后重试）' }[e.code] || '') : '';
        line.textContent = hh(dt.getHours()) + ':' + hh(dt.getMinutes()) + ':' + hh(dt.getSeconds()) + '  ' + (EV[e.ev] || e.ev) + (detail ? '  ' + detail : ''); box.appendChild(line); } }
    const dl = $('events'); dl.textContent = '';
    for (const [k, v] of Object.entries(d.events).sort((a, b) => b[1] - a[1])) { if (k === 'http_101') continue; const box = document.createElement('div'); const dt = document.createElement('dt'); dt.textContent = LABEL[k] || k; const dd = document.createElement('dd'); dd.textContent = v; box.append(dt, dd); dl.appendChild(box); }
  }
  async function test() {
    const b = $('test'), out = $('out'); b.disabled = true; out.className = ''; out.textContent = '测试中…';
    try {
      const r = await (await fetch(base + '/selftest', { method: 'POST' })).json();
      out.className = r.ok ? 'ok' : 'bad';
      out.textContent = r.ok ? '通：收到 Telegram 的握手应答（' + r.bytes + ' 字节），用时 ' + r.ms + ' ms。' : '不通：' + (r.error === 'too_fast' ? '刚测过，请几秒后再试' : (r.error === 'no_reply' ? '连接上了但 Telegram 没有应答' : (r.error || '未知错误'))) + '，用时 ' + r.ms + ' ms。';
    } catch (err) { out.className = 'bad'; out.textContent = '不通：' + err.message; }
    b.disabled = false;
  }
  const STATUS = { success: '正常完成', clientDisconnected: '客户端主动断开（正常）', responseStreamDisconnected: '连接在收尾时断开（正常）', loadShed: 'Cloudflare 繁忙，请求被拒绝', scriptThrewException: '脚本异常（需要排查）', canceled: '请求被取消（正常）' };
  function card(text, label) { const c = document.createElement('div'); c.className = 'card'; const b = document.createElement('b'); b.textContent = text; const sm = document.createElement('small'); sm.textContent = label; c.append(b, sm); return c; }
  function row(list, label, value) { const box = document.createElement('div'); const dt = document.createElement('dt'); dt.textContent = label; const dd = document.createElement('dd'); dd.textContent = value; box.append(dt, dd); list.appendChild(box); }
  async function account() {
    const box = $('acct');
    try {
      const d = await (await fetch(base + '/account', { cache: 'no-store' })).json();
      if (!d.ok) { box.className = 'hint'; box.textContent = d.error === 'not_configured' ? '未配置统计令牌，读不到全站数据。' : '暂时读不到 Cloudflare 统计，稍后自动重试。'; return; }
      box.className = ''; box.textContent = '';
      const cards = document.createElement('div'); cards.className = 'cards four';
      cards.append(card(d.lastHour.requests, '最近 60 分钟请求'), card(d.lastHour.errors, '其中出错'), card(d.lastHour.subrequests, '最近 60 分钟连向 Telegram'), card(d.today.requests, '今天请求（北京时间）'));
      const chart = document.createElement('div'); chart.className = 'chart'; const peak = Math.max(1, ...d.buckets.map(x => x.requests));
      for (const x of d.buckets) {
        const col = document.createElement('div'); col.className = 'col';
        col.title = new Date(x.t).toTimeString().slice(0, 5) + ' 起的 5 分钟：' + x.requests + ' 次请求' + (x.errors ? '，' + x.errors + ' 次出错' : '');
        const bar = document.createElement('i'); bar.style.height = Math.round(x.requests / peak * 56) + 'px'; if (x.errors) bar.className = 'err';
        const lb = document.createElement('small'); lb.textContent = new Date(x.t).toTimeString().slice(0, 5);
        col.append(bar, lb); chart.appendChild(col);
      }
      const cap = document.createElement('p'); cap.className = 'hint'; cap.textContent = '每 5 分钟的请求数，最高的一格 ' + peak + ' 次（红色表示该时段有出错；鼠标停在上面可看具体数字）';
      const dl = document.createElement('dl');
      for (const [k, v] of Object.entries(d.lastHour.byStatus).sort((a, b) => b[1] - a[1])) row(dl, STATUS[k] || k, v);
      box.append(cards, chart, cap, dl);
    } catch (err) { box.className = 'hint'; box.textContent = '暂时读不到 Cloudflare 统计，稍后自动重试。'; }
  }
  $('test').addEventListener('click', test); load(); test(); setInterval(load, 5000); account(); setInterval(account, 20000);
})();
</script></body></html>`;
}

const route = async (req, env) => {
  const url = new URL(req.url), { pathname: path, origin } = url, { method, headers } = req; let cfg;
  try { cfg = mkCfg(env); } catch { return ['/', '/health', '/api/v1/session', '/api/v1/ws'].includes(path) ? reply(null, 500) : reply(); }
  if (path === '/' && (method === 'GET' || method === 'HEAD')) { let host = null; if (method === 'GET') { try { host = await bridge(url, cfg.secret); } catch {} } if (host) { const boot = await mkBoot(cfg.boot, cfg.opt.bootTtl); const page = mkPage(host, boot, cfg.opt.sessTtl * 1000); return new Response(page.body, { status: 200, headers: { 'Content-Type': 'text/html; charset=utf-8', 'Content-Security-Policy': page.csp, 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff', 'Permissions-Policy': [ 'accelerometer=()', 'autoplay=()', 'camera=()', 'clipboard-read=()', 'clipboard-write=()', 'display-capture=()', 'encrypted-media=()', 'fullscreen=()', 'geolocation=()', 'gyroscope=()', 'hid=()', 'idle-detection=()', 'magnetometer=()', 'microphone=()', 'midi=()', 'payment=()', 'picture-in-picture=()', 'publickey-credentials-create=()', 'publickey-credentials-get=()', 'screen-wake-lock=()', 'serial=()', 'usb=()', 'web-share=()', 'xr-spatial-tracking=()', ].join(', '), }, }); } return new Response(method === 'HEAD' ? null : '<!doctype html><meta charset="utf-8"><title>Connection</title>', { status: 200, headers: { 'Content-Type': 'text/html; charset=utf-8' }, }); }
  if (path === '/health') { return new Response('{"ok":true}', { headers: { 'content-type': 'application/json; charset=utf-8' }, }); }
  const clean = path.replace(/\/+$/, '') || '/';
  if (cfg.panel && (clean === `/${cfg.panel}` || clean === `/${cfg.panel}/stats` || clean === `/${cfg.panel}/selftest` || clean === `/${cfg.panel}/account`)) return panelRoute(req, cfg);
  if (path === '/api/v1/session') { const auth = bearer(headers.get('Authorization')); if (method === 'DELETE') { if (!auth || !(await verify(auth, cfg.boot, 'session'))) { return reply(); } let lease = leases.get(auth); if (!lease) leases.set(auth, lease = mkLease(auth)); lease.deleted = true; cfg.log('session_delete', {}); return reply(null, 204); } if (method !== 'POST' || !auth || !binary(req)) { return reply(); } const renew = await verify(auth, cfg.boot, 'session', cfg.opt.sessTtl); if (!renew && !(await authBoot(auth, cfg.boot))) { cfg.log('session_denied', {}); return reply(); } try { const body = await readSmall(req, 1024); if (!body) { cfg.log('session_denied', { why: 'body' }); return reply(); } hello(body); const token = await mkSess(cfg.boot, cfg.opt.sessTtl); cfg.log('session_create', { renew }); return new Response(enc(0x11, 0), { status: 200, headers: { 'Content-Type': 'application/octet-stream', 'Cache-Control': 'no-store', 'X-Session-Token': token, 'X-Carrier-Mode': 'websocket-lanes', }, }); } catch { return reply(); } }
  if (path !== '/api/v1/ws' || method !== 'GET' || headers.get('Upgrade')?.toLowerCase() !== 'websocket' || (headers.has('Origin') && headers.get('Origin') !== origin)) { return reply(); }
  const offers = protos(req); const proto = offers.length === 1 ? offers[0] : null;
  const parts = proto?.split('.') ?? [], [kind, token = '', id] = parts, sid = Number(id);
  if (parts.length !== 3 || kind !== 'tproxy-lane-v1' || !/^[1-9][0-9]{0,7}$/.test(id) || sid > 0xffffff || !(await verify(token, cfg.boot, 'session'))) { return reply(); } const now = Date.now();
  for (const [key, v] of leases) if (v.expires <= now && !v.active.size) leases.delete(key); let lease = leases.get(token);
  if (!lease) { if (leases.size >= 4096) return reply(null, 503); leases.set(token, lease = mkLease(token)); }
  if (lease.deleted || lease.used.has(sid) || lease.active.size >= 128 || lease.used.size >= 4096) { return reply(null, 409); } lease.used.add(sid); lease.active.add(sid);
  const sess = mkSession({ secret: cfg.key, sid, lease, opt: cfg.opt, log: cfg.log, onClose: () => lease.active.delete(sid) }); const { 0: client, 1: server } = new WebSocketPair();
  try { sess.attach(server); } catch { sess.close(); return reply(null, 409); }
  return new Response(null, { status: 101, webSocket: client, headers: { 'Sec-WebSocket-Protocol': proto, 'Sec-WebSocket-Extensions': '', }, }); };
export const _internals = { enc, getFrame, frames, check, headOf, mkHead, getKey, hostOf, mkCap, mkCtr, step, cipher, mkPkt, mkToken, mkBoot, mkSess, verify, hello, mkCfg, readSmall, mkPage, bridge, hosts, u8, cat, un64, mkWire, panelPath, statsJson, selfTest, mkPanel, accountStats, acctCache, sharedStats, shareFlush, dial, resetStats: (keep = {}) => { for (const k of Object.keys(STATS.events || {})) delete STATS.events[k]; STATS.since = keep.since; STATS.last = keep.last; } };