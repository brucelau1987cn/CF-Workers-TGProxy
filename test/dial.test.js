import { describe, it, expect, afterEach, vi } from 'vitest';
import { _internals as I } from '../telegram_webproxy.js';

// A fake WebSocket: the first KWS host fails, the second one opens with the right subprotocol.
function fakeWebSocket(failAll) {
  return class {
    constructor(url, protocol) { this.url = url; this.protocol = protocol; this.l = {};
      const fail = failAll ? true : url.includes('//kws1.web.');
      setTimeout(() => { if (fail) { for (const f of this.l.error || []) f({}); for (const f of this.l.close || []) f({ code: 1006 }); }
        else { this.protocol = 'binary'; for (const f of this.l.open || []) f({}); } }, 1); }
    addEventListener(t, f) { (this.l[t] = this.l[t] || []).push(f); }
    send() {} close() {}
  };
}

describe('dial outcomes are counted with a reason', () => {
  afterEach(() => vi.unstubAllGlobals());

  it('records a failed attempt and then a successful one', async () => {
    vi.stubGlobal('WebSocket', fakeWebSocket(false));
    const before = I.statsJson().dial;
    const wire = await I.dial({ target: 0, media: false, opt: {}, log: () => {} });
    expect(typeof wire.write).toBe('function'); wire.close();
    const after = I.statsJson().dial;
    expect(after.ok - before.ok).toBe(1); expect(after.fail.error - (before.fail.error || 0)).toBe(1);
    expect(after.msSum).toBeGreaterThanOrEqual(before.msSum);
  });

  it('gives up after every host failed', async () => {
    vi.stubGlobal('WebSocket', fakeWebSocket(true));
    await expect(I.dial({ target: 1, media: true, opt: {}, log: () => {} })).rejects.toThrow(); // kws2-1 first, then kws2: both fail
    const d = I.statsJson().dial;
    expect(d.fail.error).toBeGreaterThanOrEqual(2);
  });
});
