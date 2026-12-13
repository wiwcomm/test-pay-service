"""Tiny webhook receiver for local demos.

Usage:
    python scripts/webhook_receiver.py [port]

It prints every received request body and responds with 204 No Content.
"""

from __future__ import annotations

import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class WebhookHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler API
        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length)
        try:
            body = json.loads(raw_body)
        except json.JSONDecodeError:
            body = raw_body.decode("utf-8", errors="replace")

        print(
            f"\n[{self.log_date_time_string()}] POST {self.path}\n"
            f"X-Webhook-Event-Id: {self.headers.get('X-Webhook-Event-Id')}\n"
            f"Body: {json.dumps(body, ensure_ascii=False, indent=2)}",
            flush=True,
        )

        self.send_response(204)
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        # Suppress the default request log; the body log above is enough.
        return


def main() -> None:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 9000
    server = ThreadingHTTPServer(("0.0.0.0", port), WebhookHandler)  # noqa: S104 - demo receiver
    print(f"Webhook receiver listening on http://0.0.0.0:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
