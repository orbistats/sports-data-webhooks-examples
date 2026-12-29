"""Python webhook receiver (standard library only). In-memory state, demo only."""
import hashlib, hmac, json, os, time
from http.server import BaseHTTPRequestHandler, HTTPServer

SECRET = os.environ["WEBHOOK_SECRET"].encode()
seen, events, settlements = set(), {}, []


class Handler(BaseHTTPRequestHandler):
    def reply(self, code):
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        if self.path != "/webhook":
            return self.reply(404)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            ts = self.headers.get("X-Forwarder-Timestamp", "")
            age = abs(time.time() - int(ts))
        except ValueError:
            return self.reply(401)
        if not 0 <= length <= 1_000_000:
            return self.reply(413)
        body = self.rfile.read(length)
        expected = "sha256=" + hmac.new(SECRET, ts.encode() + b"." + body, hashlib.sha256).hexdigest()
        given = self.headers.get("X-Forwarder-Signature", "")
        if age > 300 or not hmac.compare_digest(expected.encode(), given.encode()):
            return self.reply(401)
        try:
            msg = json.loads(body)
            key, data = msg["id"], msg["data"]
            event_id = data["orbistatsId"]
        except (ValueError, KeyError, TypeError):
            return self.reply(400)
        if key not in seen:
            if msg.get("type") == "settlement":
                settlements.append(data)
            else:
                old = events.get(event_id, {})
                if msg["cursor"] > old.get("cursor", -1):
                    events[event_id] = {**old, **data, "cursor": msg["cursor"]}
            seen.add(key)
            print("applied", key, flush=True)
        self.reply(200)


if __name__ == "__main__":
    print("listening on http://127.0.0.1:3000/webhook", flush=True)
    HTTPServer(("127.0.0.1", 3000), Handler).serve_forever()
