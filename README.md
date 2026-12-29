# Sports Data Webhook Examples | Orbistats

Forward live sports events from the Orbistats feed to your own webhook endpoint.

> **Orbistats does not document native webhooks.** Registration, signing, retries and replay are not part of the current developer documentation. These examples read the documented SSE stream and POST each message to *your* endpoint. The signing and retry behaviour here belongs to this repository. See the [webhook forwarding guide](https://orbistats.com/api/webhooks-api.html).

These are educational examples, not an official SDK. They have been tested against a synthetic mock feed, not the live or sandbox API.

```
Orbistats SSE  -->  forwarder (your server)  -->  your webhook receiver
                    cursor, retries, signing      verify, de-duplicate, apply
```

## Quickstart without an API key

Needs Node.js 20 or later. No packages to install. Run each block in its own terminal.

```bash
npm run mock                                  # 1. synthetic feed
```
```bash
WEBHOOK_SECRET=dev-secret npm run receiver    # 2. your webhook
```
```bash
ORBISTATS_BASE_URL=http://127.0.0.1:4000 ORBISTATS_API_KEY=mock-key \
WEBHOOK_URL=http://127.0.0.1:3000/webhook WEBHOOK_SECRET=dev-secret \
npm run forward                               # 3. forwarder
```

Prefer Python? Replace step 2 with `WEBHOOK_SECRET=dev-secret python3 examples/receiver.py`.

The mock closes after three messages, so the forwarder keeps reconnecting. Stop it with Ctrl+C. Delete `.cursor-events` to replay.

## Using the real feed

Set `ORBISTATS_BASE_URL` to the host Orbistats gives you (or `https://sandbox.orbistats.com/`) and `ORBISTATS_API_KEY` to your customer key. The key is sent as `X-Customer-Key`. Keep it server-side. `.env.example` lists the variables; the scripts do not load `.env` by themselves (`node --env-file=.env src/forwarder.mjs` does).

Set `CHANNEL=settlements` in a second process to forward settlements.

## Webhook contract (defined by this repository)

Body:

```json
{ "id": "provider-event:1043", "type": "provider-event", "cursor": 1043, "data": { "orbistatsId": "SYNTHETIC_EVENT_1" } }
```

| Header | Value |
| --- | --- |
| `x-forwarder-event-id` | Same as `id`; use it to de-duplicate |
| `x-forwarder-timestamp` | Unix seconds |
| `x-forwarder-signature` | `sha256=` + HMAC-SHA256 of `timestamp.body` |

| Your response | Forwarder behaviour |
| --- | --- |
| 2xx | Saves the cursor and continues |
| 400, 413, 422 | Writes to the dead-letter file and continues |
| Anything else, or no reply in 10 s | Retries with backoff; later messages wait |

Delivery is at least once, so your receiver must be idempotent.

## Before production

- Receivers keep state in memory. Store the message durably **before** returning 2xx.
- Delivery is one message at a time to keep order. For high volume, queue and partition by `orbistatsId`.
- Run one forwarder per channel and keep its cursor on persistent disk.
- The replay window is not documented. After a long outage, rebuild state from `GET /api/customer/provider-data`.
- Use HTTPS for your webhook.

## Tests

`npm test` runs the forwarder against the synthetic feed and a local receiver.

## Documentation

- [Orbistats API Documentation](https://docs.orbistats.com/)
- [Real-time APIs](https://docs.orbistats.com/realtime-apis/index.html)
- [Reconnection](https://docs.orbistats.com/realtime-apis/reconnection.html)
- [Sports Data API](https://orbistats.com/api/sports-data-api.html)
