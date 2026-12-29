// Local stand-in for the feed, serving SYNTHETIC data. Not the Orbistats API.
import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const load = (f) => JSON.parse(readFileSync(new URL(`../sample-data/${f}`, import.meta.url)));

export function createMockFeed(key) {
  return createServer((req, res) => {
    if (req.headers['x-customer-key'] !== key) { res.writeHead(401); return res.end(); }
    const settle = req.url.startsWith('/api/customer/settlements/stream');
    const name = settle ? 'settlement' : 'provider-event';
    const data = load(`${name}.synthetic.json`);
    const last = Number(req.headers['last-event-id'] ?? 0);
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    for (const id of [1, 2, 3].filter((n) => n > last)) {
      const payload = settle ? { ...data, sequence: id } : data;
      res.write(`event: ${name}\nid: ${id}\ndata: ${JSON.stringify(payload)}\n\n`);
    }
    res.end();
  });
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  createMockFeed(process.env.ORBISTATS_API_KEY || 'mock-key').listen(4000, '127.0.0.1',
    () => console.log('mock feed on http://127.0.0.1:4000'));
}
