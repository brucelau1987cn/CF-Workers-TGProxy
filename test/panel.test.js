import { describe, it, expect, vi } from 'vitest';
import worker, { _internals as I } from '../telegram_webproxy.js';

const SECRET = '00112233445566778899aabbccddeeff', BOOT = 'a'.repeat(48);
const env = (extra = {}) => ({ SECRET, BOOT, ...extra });
const get = (path, extra = {}, init) => worker.fetch(new Request('https://proxy.example' + path, init), env(extra));
const read = async (path, extra = {}, init) => { const r = await get(path, extra, init); return { r, text: await r.text() }; };

// A fake KWS: derives its keys from the obfuscation head the worker sent and answers with an encrypted resPQ echoing the nonce.
function fakeKws(reply = true) {
  const state = { head: null, nonce: null, closed: 0 };
  const dial = async () => {
    let enc = null, dec = null;
    return {
      get ready() { return Promise.resolve(); }, get closed() { return false; },
      write: async v => { const b = new Uint8Array(v); if (!enc) { state.head = b.slice(0, 56); enc = await I.cipher(state.head, new Uint8Array(0), true); dec = await I.cipher(state.head, new Uint8Array(0), false); await dec.crypt(b); } else { state.nonce = new Uint8Array(await dec.crypt(b)).slice(25, 41); } },
      readPack: async () => { const nonce = state.nonce; if (!reply || !nonce) { return new Promise(() => {}); } const body = new Uint8Array(72), v = new DataView(body.buffer); v.setUint32(20, 0x05162463, true); body.set(nonce, 24); return enc.crypt(I.cat(new Uint8Array([18]), body)); },
      close: () => { state.closed++; },
    };
  };
  return { state, dial };
}

describe('status panel', () => {
  it('does not exist unless PANEL_PATH is set, and rejects weak or malformed paths', async () => {
    expect((await get('/panel-7k')).status).toBe(404);
    expect((await get('/panel-7k/stats')).status).toBe(404);
    for (const bad of ['ab', 'a/b', 'ops?x', 'ops#x', '../x', '  ', '<script>']) expect(I.panelPath(bad), bad).toBe('');
    expect(I.panelPath('panel-7k')).toBe('panel-7k'); expect(I.panelPath('/Panel-7K/')).toBe('panel-7k');
  });

  it('serves the page only on the configured path, without leaking secrets', async () => {
    const { r, text } = await read('/panel-7k', { PANEL_PATH: 'panel-7k' });
    expect(r.status).toBe(200); expect(r.headers.get('content-type')).toContain('text/html');
    expect(r.headers.get('cache-control')).toBe('no-store'); expect(r.headers.get('x-robots-tag')).toContain('noindex');
    expect(text).toContain('TGProxy'); expect(r.headers.get('content-security-policy')).toContain("script-src 'nonce-");
    expect(text).not.toContain(SECRET); expect(text).not.toContain(BOOT);
    expect((await get('/other', { PANEL_PATH: 'panel-7k' })).status).toBe(404);
    expect((await get('/panel-7k', { PANEL_PATH: 'panel-7k' }, { method: 'POST' })).status).toBe(405);
    expect((await get('/panel-7k/selftest', { PANEL_PATH: 'panel-7k' })).status).toBe(405); // self-test is POST-only
    expect((await get('/panel-7k/', { PANEL_PATH: 'panel-7k' })).status).toBe(200);
  });

  it('ships a page script that parses (template-literal escapes can silently corrupt it)', async () => {
    const html = I.mkPanel().replaceAll('__NONCE__', 'n');
    const script = /<script nonce="n">([\s\S]*?)<\/script>/.exec(html)[1];
    expect(() => new Function(script)).not.toThrow();
    expect(html.match(/<style nonce="n">/)).toBeTruthy(); expect(html).not.toContain('\\/');
  });

  it('reports aggregate numbers and live lanes only', async () => {
    const { r, text } = await read('/panel-7k/stats', { PANEL_PATH: 'panel-7k' });
    expect(r.status).toBe(200);
    const d = JSON.parse(text);
    expect(d).toMatchObject({ ok: true, version: '1.2.0', active: { sessions: 0, lanes: 0, inflight: 0 }, traffic: { up: 0, dn: 0 }, lanes: [] });
    expect(d.events.http_200).toBeGreaterThan(0); expect(typeof d.since).toBe('number');
    expect(JSON.stringify(d)).not.toContain(SECRET); expect(JSON.stringify(d)).not.toContain(BOOT);
  });

  it('self-test passes against a replying upstream and fails cleanly otherwise', async () => {
    const good = await I.selfTest({}, { dial: fakeKws().dial });
    expect(good.ok, JSON.stringify(good)).toBe(true); expect(good.bytes).toBe(73); expect(good.dc).toBe(1);
    // a second run inside the 3 s window is throttled; after the window a failing dial is reported, not thrown
    expect(await I.selfTest({}, { dial: fakeKws().dial })).toMatchObject({ ok: null, error: 'too_fast' });
    const now = Date.now; let shift = 5000; const spy = vi.spyOn(Date, 'now').mockImplementation(() => now() + shift);
    const slow = await I.selfTest({}, { dial: async () => { throw Error('dial failed'); } });
    expect(slow).toMatchObject({ ok: false, error: 'dial failed' });
    shift = 10000;
    const silent = async () => { const k = await fakeKws(false).dial(); return { ...k, readPack: () => Promise.race([k.readPack(), new Promise(ok => setTimeout(() => ok(null), 50))]) }; };
    const quiet = await I.selfTest({}, { dial: silent });
    expect(quiet).toMatchObject({ ok: false, error: 'no_reply' });
    spy.mockRestore();
  });
});
