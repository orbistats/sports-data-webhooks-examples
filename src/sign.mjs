// Signing scheme defined by THIS repository. It is not an Orbistats feature.
import { createHmac, timingSafeEqual } from 'node:crypto';

export const sign = (secret, timestamp, body) =>
  'sha256=' + createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex');

export function verify(secret, timestamp, body, signature, toleranceSec = 300) {
  if (!timestamp || !signature) return false;
  if (!(Math.abs(Date.now() / 1000 - Number(timestamp)) <= toleranceSec)) return false;
  const a = Buffer.from(sign(secret, timestamp, body));
  const b = Buffer.from(signature);
  return a.length === b.length && timingSafeEqual(a, b);
}
