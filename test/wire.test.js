import { describe, it, expect, afterAll } from 'vitest';
import { WebSocketServer } from 'ws';
import { _internals as I } from '../telegram_webproxy.js';

// 用真实 WebSocket 服务端验证 mkWire：拨号成功/子协议不符、写入、下行小包汇聚、对端关闭。
const servers = [];
afterAll(async () => { for (const s of servers) await new Promise(ok => s.close(ok)); });
const serve = protocol => {
  const wss = new WebSocketServer({ port: 0, handleProtocols: () => protocol });
  servers.push(wss);
  const conn = new Promise(ok => wss.once('connection', sock => ok(sock)));
  return { conn, url: `ws://127.0.0.1:${wss.address().port}` };
};

describe('mkWire over a real socket', () => {
  it('rejects when the server does not select the "binary" subprotocol', async () => {
    const { url } = serve('other');
    const wire = I.mkWire(new WebSocket(url, 'binary'), 5000);
    await expect(wire.ready).rejects.toThrow();
    expect(wire.closed).toBe(true);
  }, 15000);
  it('writes upstream and coalesces downstream messages', async () => {
    const { url, conn } = serve('binary');
    const wire = I.mkWire(new WebSocket(url, 'binary'), 5000);
    const sock = await conn;
    const seen = new Promise(ok => sock.once('message', d => ok(new Uint8Array(d))));
    await wire.ready;
    await wire.write(new Uint8Array([1, 2, 3]));
    expect([...(await seen)]).toEqual([1, 2, 3]);
    sock.send(new Uint8Array([9]));
    sock.send(new Uint8Array([8]));
    sock.send(new Uint8Array([7]));
    const packs = [];
    for (let i = 0; i < 3; i++) {
      const p = await Promise.race([wire.readPack(), new Promise(r => setTimeout(() => r(null), 500))]);
      if (p) packs.push(p);
    }
    expect([...I.cat(...packs)]).toEqual([9, 8, 7]);
    sock.close(1000);
    expect(await wire.readPack()).toBeNull();
    expect(wire.closed).toBe(true);
    wire.close();
  }, 15000);
});
