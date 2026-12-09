import { describe, it, expect, afterEach, beforeEach } from 'vitest';
import worker, { _internals as I } from '../telegram_webproxy.js';

// Minimal D1 stand-in: records what the worker writes and serves back whatever rows it is given.
const SECRET = '00112233445566778899aabbccddeeff', BOOT = 'a'.repeat(48);
function fakeD1(rows) {
  const state = { writes: [] };
  const db = {
    prepare: sql => ({ sql, bind: (...a) => ({ sql, a, all: async () => ({ results: rows.filter(r => r.updated >= a[0]) }), run: async () => ({}) }) }),
    batch: async st => { const w = st.filter(x => !x.sql.startsWith('select')).map(x => ({ sql: x.sql, a: x.a })); if (w.length) state.writes.push(w); return st.map(x => ({ results: x.sql.startsWith('select iid') ? rows.filter(r => r.updated >= x.a[0]) : [] })); },
  };
  return { db, state };
}
const snap = (lanes, extra = {}) => JSON.stringify({ since: 1000, last: 5000, active: { sessions: 1, lanes: lanes.length, inflight: 3 }, traffic: { up: 100, dn: 200 }, events: { lane_open: 4 }, lanes, ...extra });
const row = (iid, age, stats) => ({ iid, updated: Date.now() - age, stats });

describe('failure events are recorded in D1', () => {
  let saved = {};
  beforeEach(() => { saved = { since: I.statsJson().since, last: I.statsJson().last }; }); // logging mutates module-level counters that other tests assert on exactly
  afterEach(() => I.resetStats(saved));
  const evSql = state => state.writes.map(w => w[0].sql).filter(x => x.startsWith('insert into ev'));
  it('keeps failures only: not successful dials, not normal closes', () => {
    const { db, state } = fakeD1([]);
    const log = I.mkCfg({ SECRET, BOOT, PANEL_PATH: 'panel-7k', PANEL_DB: db }).log;
    log('dial', { host: 'kws1.web.telegram.org', ok: true, ms: 900 }); log('lane_close', { sid: 1, code: 1000 }); log('session_create', {});
    expect(state.writes).toHaveLength(0);
    log('dial', { host: 'kws1.web.telegram.org', ok: false, why: 'timeout', ms: 7500 }); log('lane_close', { sid: 1, code: 1008 }); log('dial_fail', { dc: 2, media: true });
    expect(evSql(state)).toHaveLength(3);
    expect(state.writes[0][0].a.slice(1)).toEqual(['dial', JSON.stringify({ host: 'kws1.web.telegram.org', ok: false, why: 'timeout', ms: 7500 })]);
    expect(state.writes[0][1].sql).toContain('delete from ev');
  });
  it('records a lane that drops within 15 s even with a normal close code, but not a long-lived one', () => {
    const { db, state } = fakeD1([]);
    const log = I.mkCfg({ SECRET, BOOT, PANEL_PATH: 'panel-7k', PANEL_DB: db }).log;
    log('lane_close', { sid: 1, code: 1000, ms: 60000, up: 1, dn: 2 });
    expect(state.writes).toHaveLength(0);
    log('lane_close', { sid: 1, code: 1000, ms: 800, up: 3, dn: 4, dc: 2, media: true });
    expect(evSql(state)).toHaveLength(1);
    expect(state.writes[0][0].a[1]).toBe('lane_close'); expect(JSON.parse(state.writes[0][0].a[2])).toMatchObject({ ms: 800, up: 3, dn: 4, dc: 2, media: true });
  });
  it('does nothing without D1', () => {
    const log = I.mkCfg({ SECRET, BOOT, PANEL_PATH: 'panel-7k' }).log;
    expect(() => log('dial_fail', { dc: 1 })).not.toThrow();
  });
});

describe('cross-isolate sharing via D1', () => {
  it('is off (local numbers only) when D1 or the panel is not configured', async () => {
    const { db } = fakeD1([]);
    expect((await I.sharedStats({ panel: 'panel-7k' })).shared).toBe('off');
    expect((await I.sharedStats({ panel: '', d1: db })).shared).toBe('off');
  });

  it('merges rows refreshed within 90 s, ignores stale and malformed rows, and never counts itself twice', async () => {
    const { db } = fakeD1([
      row('b', 10000, snap([{ sid: 9, dc: 2, media: true, up: 5, dn: 6, ageMs: 4000 }])),
      row('c', 80000, snap([{ sid: 1, dc: 4, media: false, up: 1, dn: 2, ageMs: 1000 }], { active: { sessions: 2, lanes: 1, inflight: 0 }, traffic: { up: 1000, dn: 3000 }, events: { lane_open: 1, dial_fail: 2 }, since: 500, last: 9000 })),
      row('d', 200000, snap([])),                 // stale
      row('e', 1000, '{not json'),                 // corrupt
      row('f', 1000, JSON.stringify({ since: 0, last: 0, active: null, traffic: null, events: null, lanes: null })), // missing fields
    ]);
    const d = await I.sharedStats({ panel: 'panel-7k', d1: db });
    expect(d.shared).toBe('on'); expect(d.instances).toBe(4); // self + b + c + f (valid row with no fields)
    expect(d.active).toEqual({ sessions: 3, lanes: 2, inflight: 3 });
    expect(d.traffic).toEqual({ up: 1100, dn: 3200 });
    expect(d.events).toEqual({ lane_open: 5, dial_fail: 2 });
    expect(d.since).toBe(500); expect(d.last).toBe(9000);
    expect(d.lanes.map(l => [l.i, l.dc, l.media])).toEqual([[2, 2, true], [3, 4, false]]);
    expect(d.lanes[1].ageMs).toBeGreaterThanOrEqual(11000); // snapshot age + time since the row was written
  });

  it('falls back to local numbers with a flag when D1 fails', async () => {
    const db = { prepare() { throw Error('d1 down'); } };
    const d = await I.sharedStats({ panel: 'panel-7k', d1: db });
    expect(d.shared).toBe('error'); expect(d.ok).toBe(true); expect(d.active.lanes).toBe(0);
  });

  it('writes one upsert row plus a reap, and does nothing without the binding', async () => {
    const { db, state } = fakeD1([]);
    const out = await I.sharedStats({ panel: 'panel-7k', d1: db }); // leaves no writes on the read path
    expect(state.writes).toHaveLength(0); expect(out.shared).toBe('on');
    // shareFlush reads the module-level ENV captured by fetch(); drive it through one request
    await workerFetch(db);
    await I.shareFlush(true); await I.shareFlush(true);
    expect(state.writes.length).toBe(2); expect(state.writes[0]).toHaveLength(2);
    const [upsert, reap] = state.writes[0];
    expect(upsert.sql).toContain('insert into live(iid, updated, stats)'); expect(upsert.a).toHaveLength(3);
    expect(JSON.parse(upsert.a[2]).lanes).toEqual([]); expect(upsert.a[2]).not.toContain('version');
    expect(reap.a[0]).toBeLessThan(upsert.a[1]);
    expect(state.writes[1][0].a[0]).toBe(state.writes[0][0].a[0]); // same isolate id on every write
  });

  it('never rejects when the write fails', async () => {
    await workerFetch({ batch() { throw Error('boom'); }, prepare: () => ({ bind: () => ({}) }) });
    await expect(I.shareFlush(true)).resolves.toBeUndefined();
  });
});

function workerFetch(db) {
  // route() only needs SECRET/BOOT for /health; the panel binding alone turns sharing on
  return worker.fetch(new Request('https://proxy.example/health'), { SECRET, BOOT, PANEL_PATH: 'panel-7k', PANEL_DB: db }, { waitUntil() {} });
}
