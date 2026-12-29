import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'node:http';
import { runOnce } from '../src/forwarder.mjs';
import { sign, verify } from '../src/sign.mjs';
import { createReceiver } from '../examples/receiver.mjs';
import { createMockFeed } from '../mock/feed.mjs';

const listen = (s) => new Promise((r) => s.listen(0, '127.0.0.1', () => r(`http://127.0.0.1:${s.address().port}`)));

async function setup(t, webhookServer, channel = 'events') {
  const feed = createMockFeed('k');
  const dir = await mkdtemp(join(tmpdir(), 'fw-'));
  t.after(() => { feed.close(); webhookServer.close(); });
  return {
    channel, key: 'k', secret: 's', retryBaseMs: 1,
    baseUrl: await listen(feed),
    webhookUrl: (await listen(webhookServer)) + '/webhook',
    cursorFile: join(dir, 'cursor'), deadLetterFile: join(dir, 'dead'),
  };
}

test('delivers events, saves cursor, resumes without repeats', async (t) => {
  const rx = createReceiver('s');
  const cfg = await setup(t, rx.server);
  assert.equal(await runOnce(cfg), 3);
  assert.equal(await readFile(cfg.cursorFile, 'utf8'), '3');
  assert.equal(await runOnce(cfg), 0);
  assert.equal(rx.events.get('SYNTHETIC_EVENT_1').cursor, 3);
});

test('delivers settlements', async (t) => {
  const rx = createReceiver('s');
  const cfg = await setup(t, rx.server, 'settlements');
  await runOnce(cfg);
  assert.deepEqual(rx.settlements.map((s) => s.sequence), [1, 2, 3]);
});

test('retries transient errors and dead-letters rejected payloads', async (t) => {
  const replies = [500, 200, 422, 200];
  let calls = 0;
  const server = createServer((req, res) => { req.resume(); res.writeHead(replies[calls++]); res.end(); });
  const cfg = await setup(t, server);
  await runOnce(cfg);
  assert.equal(calls, 4);
  assert.match(await readFile(cfg.deadLetterFile, 'utf8'), /provider-event:2/);
});

test('stops on a bad feed key', async (t) => {
  const cfg = await setup(t, createReceiver('s').server);
  await assert.rejects(runOnce({ ...cfg, key: 'wrong' }), (e) => e.fatal === true);
});

test('rejects tampered and stale signatures', () => {
  const now = String(Math.floor(Date.now() / 1000));
  assert.ok(verify('s', now, '{}', sign('s', now, '{}')));
  assert.ok(!verify('s', now, '{"x":1}', sign('s', now, '{}')));
  assert.ok(!verify('s', '1', '{}', sign('s', '1', '{}')));
});
