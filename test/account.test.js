import { describe, it, expect, vi, afterEach, beforeEach } from 'vitest';
import worker, { _internals as I } from '../telegram_webproxy.js';

const SECRET = '00112233445566778899aabbccddeeff', BOOT = 'a'.repeat(48), TOKEN = 'token-' + 'x'.repeat(30);
const NOW = Date.parse('2026-12-09T09:30:00Z');
const cfg = { token: TOKEN, account: 'acct1', script: 'tgproxy' };
const gql = (rows, days = []) => async () => ({ json: async () => ({ data: { viewer: { accounts: [{ hour: rows, days }] } } }) });
const r = (status, minute, requests, errors = 0, sub = 0) => ({ dimensions: { status, datetimeMinute: minute }, sum: { requests, errors, subrequests: sub } });
afterEach(() => vi.unstubAllGlobals());
beforeEach(() => { I.acctCache.at = 0; I.acctCache.data = null; });

describe('account-wide analytics', () => {
  it('is off when the token or ids are missing', async () => {
    expect(await I.accountStats(null)).toEqual({ ok: false, error: 'not_configured' });
    expect(await I.accountStats({ token: TOKEN })).toEqual({ ok: false, error: 'not_configured' });
    const res = await worker.fetch(new Request('https://proxy.example/panel-7k/account'), { SECRET, BOOT, PANEL_PATH: 'panel-7k' });
    expect(res.status).toBe(200); expect(await res.json()).toEqual({ ok: false, error: 'not_configured' });
  });

  it('aggregates the last hour into 5-minute buckets and splits today / yesterday by Beijing date', async () => {
    const sent = [];
    const fetch = async (url, init) => { sent.push([url, JSON.parse(init.body)]); return gql([
      r('success', '2026-12-09T09:05:00', 10, 0, 3), r('success', '2026-12-09T09:07:00', 5, 0, 2), r('loadShed', '2026-12-09T09:07:00', 1, 1),
      r('clientDisconnected', '2026-12-09T08:40:00', 2),
    ], [{ dimensions: { date: '2026-12-09' }, sum: { requests: 40, errors: 1, subrequests: 9 } }, { dimensions: { date: '2026-12-08' }, sum: { requests: 7, errors: 0, subrequests: 0 } }])(); };
    const d = await I.accountStats(cfg, { fetch, now: () => NOW });
    expect(d.ok).toBe(true);
    expect(d.lastHour).toMatchObject({ requests: 18, errors: 1, subrequests: 5, byStatus: { success: 15, loadShed: 1, clientDisconnected: 2 } });
    expect(d.today).toEqual({ requests: 40, errors: 1, subrequests: 9 }); expect(d.yesterday.requests).toBe(7);
    expect(d.buckets).toHaveLength(12);
    const withData = d.buckets.filter(b => b.requests);
    expect(withData).toEqual([{ t: Date.parse('2026-12-09T08:40:00Z'), requests: 2, errors: 0 }, { t: Date.parse('2026-12-09T09:05:00Z'), requests: 16, errors: 1 }]); // 09:05 and 09:07 share the 09:05 bucket
    expect(sent).toHaveLength(1); expect(sent[0][0]).toBe('https://api.cloudflare.com/client/v4/graphql');
    expect(sent[0][1].variables).toEqual({ a: 'acct1', n: 'tgproxy' });
    expect(sent[0][1].query).toContain('datetime_geq:"2026-12-09T08:30:00Z"'); expect(sent[0][1].query).toContain('datetime_geq:"2026-12-07T16:00:00Z"'); // yesterday starts at Beijing midnight of Dec 8 (= Dec 7 16:00 UTC)
    expect(JSON.stringify(d)).not.toContain(TOKEN);
    // cached for 20 s, then refetched
    const d2 = await I.accountStats(cfg, { fetch, now: () => NOW + 5000 });
    expect(d2).toBe(d); expect(sent).toHaveLength(1);
    await I.accountStats(cfg, { fetch, now: () => NOW + 25000 }); expect(sent).toHaveLength(2);
  });

  it('reports failures without throwing and never exposes the token', async () => {
    const broken = [async () => ({ json: async () => ({ errors: [{ message: 'nope' }] }) }), async () => { throw Error('boom ' + TOKEN); }];
    for (const fetch of broken) {
      const d = await I.accountStats(cfg, { fetch, now: () => Date.now() });
      expect(d).toEqual({ ok: false, error: 'unavailable' }); expect(JSON.stringify(d)).not.toContain(TOKEN);
    }
  });
});
