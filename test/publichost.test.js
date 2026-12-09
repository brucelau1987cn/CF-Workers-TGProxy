import { describe, it, expect } from 'vitest';
import worker, { _internals as I } from '../telegram_webproxy.js';

// A CDN in front rewrites the origin Host to the workers.dev name; PUBLIC_HOST keeps the link
// (whose capability is derived from the public hostname) valid in that setup.
// A wrong capability gets a bare page without the bridge script (status is still 200 by design).
const SECRET = '00112233445566778899aabbccddeeff', BOOT = 'a'.repeat(48);
const cap = async host => I.mkCap(SECRET, host);
const page = async (c, env) => (await worker.fetch(new Request(`https://x.workers.dev/?bridge=${c}`), { SECRET, BOOT, ...env }, {})).text();

describe('PUBLIC_HOST: capability is tied to the public hostname, not the Host the request arrived with', () => {
  it('accepts the public-host capability on another hostname only when PUBLIC_HOST says so', async () => {
    const good = await cap('cf.example.com'), own = await cap('x.workers.dev');
    expect(await page(own, {})).toContain('function renew()');            // plain workers.dev: the arrival hostname is used
    expect(await page(good, {})).not.toContain('<script');
    expect(await page(good, { PUBLIC_HOST: 'CF.example.com ' })).toContain('function renew()'); // trimmed, case-insensitive
    expect(await page(own, { PUBLIC_HOST: 'cf.example.com' })).not.toContain('<script');
  });
});
