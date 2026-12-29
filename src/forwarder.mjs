// Reads the Orbistats SSE feed and POSTs each message to your webhook.
import { readFile, writeFile, rename, appendFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { sign } from './sign.mjs';

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const backoff = (attempt, base = 1000) =>
  Math.max(Math.min(250, base), Math.random() * Math.min(30_000, base * 2 ** attempt));

const CHANNELS = {
  events: { path: '/api/customer/provider-data/stream', event: 'provider-event' },
  settlements: { path: '/api/customer/settlements/stream', event: 'settlement' },
};

// Minimal SSE parser: yields { event, id, data } from a fetch body.
export async function* parseSSE(body, idleMs) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let frame = { event: 'message', id: null, data: [] };
  try {
    while (true) {
      // The watchdog runs only while waiting for bytes, not while delivering.
      let timer;
      const idle = new Promise((_, rej) => {
        timer = setTimeout(() => rej(new Error('stream idle')), idleMs);
      });
      const { value, done } = await Promise.race([reader.read(), idle])
        .finally(() => clearTimeout(timer));
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split(/\r?\n/);
      buffer = lines.pop();
      for (const line of lines) {
        if (line === '') {
          if (frame.data.length) yield { ...frame, data: frame.data.join('\n') };
          frame = { event: 'message', id: null, data: [] };
          continue;
        }
        const i = line.indexOf(':');
        if (i === 0) continue; // comment
        const field = i < 0 ? line : line.slice(0, i);
        const val = i < 0 ? '' : line.slice(i + 1).replace(/^ /, '');
        if (field === 'data') frame.data.push(val);
        else if (field === 'event' || field === 'id') frame[field] = val;
      }
    }
  } finally {
    reader.cancel().catch(() => {});
  }
}

// Retries transient failures until delivered, so order is preserved.
export async function deliver(cfg, envelope) {
  const body = JSON.stringify(envelope);
  for (let attempt = 0; ; attempt++) {
    const ts = String(Math.floor(Date.now() / 1000));
    let status = 0;
    try {
      const res = await fetch(cfg.webhookUrl, {
        method: 'POST',
        redirect: 'manual',
        signal: AbortSignal.timeout(10_000),
        headers: {
          'content-type': 'application/json',
          'x-forwarder-event-id': envelope.id,
          'x-forwarder-timestamp': ts,
          'x-forwarder-signature': sign(cfg.secret, ts, body),
        },
        body,
      });
      status = res.status;
      await res.body?.cancel();
    } catch { /* network error or timeout: retry */ }
    if (status >= 200 && status < 300) return true;
    // These mean this payload will never be accepted: set it aside and move on.
    if ([400, 413, 422].includes(status)) return false;
    console.warn(`delivery ${envelope.id} failed (status ${status}), retrying`);
    await sleep(backoff(attempt, cfg.retryBaseMs));
  }
}

const loadCursor = async (file) => {
  try { return (await readFile(file, 'utf8')).trim() || '0'; }
  catch (e) { if (e.code === 'ENOENT') return '0'; throw e; }
};
const saveCursor = async (file, id) => {
  await writeFile(`${file}.tmp`, id);
  await rename(`${file}.tmp`, file);
};

// One connection: forward messages until the stream ends or fails.
export async function runOnce(cfg) {
  const channel = CHANNELS[cfg.channel];
  if (!channel) throw Object.assign(new Error(`unknown channel: ${cfg.channel}`), { fatal: true });
  const cursor = await loadCursor(cfg.cursorFile);
  const url = new URL(channel.path, cfg.baseUrl);
  if (cfg.channel === 'settlements') url.searchParams.set('since', cursor);
  const headers = { 'X-Customer-Key': cfg.key, Accept: 'text/event-stream' };
  if (cursor !== '0') headers['Last-Event-ID'] = cursor;

  const res = await fetch(url, { headers });
  if (res.status === 401 || res.status === 403) {
    throw Object.assign(new Error(`auth failed (${res.status}): check your key`), { fatal: true });
  }
  if (!res.ok) throw new Error(`feed returned ${res.status}`);

  let count = 0;
  for await (const frame of parseSSE(res.body, cfg.idleMs ?? 45_000)) {
    if (frame.event !== channel.event || !frame.id) continue;
    let data;
    try { data = JSON.parse(frame.data); }
    catch { console.warn(`skipping non-JSON frame ${frame.id}`); continue; }
    // Accept either the bare payload or a { type, data } wrapper.
    if (data?.type === channel.event && data.data) data = data.data;
    const envelope = { id: `${channel.event}:${frame.id}`, type: channel.event, cursor: Number(frame.id), data };
    if (!(await deliver(cfg, envelope))) {
      await appendFile(cfg.deadLetterFile, JSON.stringify(envelope) + '\n');
    }
    await saveCursor(cfg.cursorFile, frame.id); // only after delivery or dead-letter
    count++;
  }
  return count;
}

export async function run(cfg) {
  for (let attempt = 0; ; attempt++) {
    try {
      if ((await runOnce(cfg)) > 0) attempt = 0;
    } catch (e) {
      if (e.fatal) throw e;
      console.warn(e.message);
    }
    await sleep(backoff(attempt));
  }
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const env = (name, fallback) => {
    const v = process.env[name] || fallback;
    if (!v) { console.error(`Missing environment variable ${name}`); process.exit(1); }
    return v;
  };
  const channel = env('CHANNEL', 'events');
  run({
    channel,
    baseUrl: env('ORBISTATS_BASE_URL'),
    key: env('ORBISTATS_API_KEY'),
    webhookUrl: env('WEBHOOK_URL'),
    secret: env('WEBHOOK_SECRET'),
    cursorFile: env('CURSOR_FILE', `.cursor-${channel}`),
    deadLetterFile: env('DEAD_LETTER_FILE', `dead-letter-${channel}.ndjson`),
  }).catch((e) => { console.error(e.message); process.exit(1); });
}
