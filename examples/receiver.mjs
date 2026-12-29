// Webhook receiver: verify, de-duplicate, apply in order. State is in memory (demo only).
import { createServer } from 'node:http';
import { pathToFileURL } from 'node:url';
import { verify } from '../src/sign.mjs';

export function createReceiver(secret) {
  const seen = new Set();
  const events = new Map();
  const settlements = [];
  const server = createServer(async (req, res) => {
    const reply = (code) => { res.writeHead(code); res.end(); };
    if (req.method !== 'POST' || req.url !== '/webhook') return reply(404);
    const chunks = [];
    let size = 0;
    for await (const c of req) {
      size += c.length;
      if (size > 1_000_000) return reply(413);
      chunks.push(c);
    }
    const body = Buffer.concat(chunks).toString('utf8');
    if (!verify(secret, req.headers['x-forwarder-timestamp'], body, req.headers['x-forwarder-signature'])) return reply(401);
    let msg;
    try { msg = JSON.parse(body); } catch { return reply(400); }
    if (!msg?.id || !msg.data?.orbistatsId) return reply(400);
    if (seen.has(msg.id)) return reply(200);
    if (msg.type === 'settlement') {
      settlements.push(msg.data);
    } else {
      const old = events.get(msg.data.orbistatsId);
      if (!old || msg.cursor > old.cursor) {
        events.set(msg.data.orbistatsId, { ...old, ...msg.data, cursor: msg.cursor });
      }
    }
    seen.add(msg.id);
    reply(200);
  });
  return { server, events, settlements };
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const secret = process.env.WEBHOOK_SECRET;
  if (!secret) { console.error('Set WEBHOOK_SECRET'); process.exit(1); }
  const { server } = createReceiver(secret);
  server.listen(3000, '127.0.0.1', () => console.log('listening on http://127.0.0.1:3000/webhook'));
}
