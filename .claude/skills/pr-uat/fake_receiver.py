#!/usr/bin/env python3
"""Local stand-in for every customer webhook endpoint, and the trap for anything that is not local.

stack.sh starts it and points the stack at it twice over:
- Endpoints a case creates use `$RECEIVER_URL/...` as their `webhook_url`, and the auto-disable notify URLs
  point here too, so every delivery the stack makes lands here.
- The web, worker and dispatcher processes get HTTP_PROXY / HTTPS_PROXY / ALL_PROXY set to this server. A
  delivery to any other host (a real-looking `webhook_url`) arrives here as a proxy request and is refused
  with 403 and logged as `blocked`, so nothing leaves the machine even if a case gets the URL wrong.

Routes (any method; the stack only POSTs):
  /status/<code>         answers with that status (a 3xx also gets a Location header)
  /slow                  holds the request past the client timeout, then answers 200
  /flaky/<n>/<name>      answers 503 the first n times for that name, then 200
  /tc2/endpoint-disabled, /bobbin/endpoint-disabled    the auto-disable notify calls: 200
  anything else          200

Every request is appended to `<dir>/receiver-requests.jsonl`: path, method, User-Agent, whether the
`webhook-signature` header verifies against one of the --api-key values, the body and the status sent back.
That file is the evidence of what a customer endpoint would have received. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--dir', required=True, type=Path)
    parser.add_argument('--port', required=True, type=int)
    parser.add_argument('--api-key', action='append', default=[], help='signing key a case uses; repeatable')
    parser.add_argument('--slow-seconds', type=float, default=30.0)
    args = parser.parse_args()

    log_path = args.dir / 'receiver-requests.jsonl'
    keys = args.api_key or ['uat-test-api-key']
    flaky_counts: dict[str, int] = {}
    lock = threading.Lock()

    def record(entry: dict) -> None:
        with lock, log_path.open('a') as f:
            f.write(json.dumps(entry) + '\n')

    class Handler(BaseHTTPRequestHandler):
        def _reply(self, status: int, extra_headers: dict | None = None) -> None:
            body = json.dumps({'status': status}).encode()
            self.send_response(status)
            for name, value in (extra_headers or {}).items():
                self.send_header(name, value)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _block(self, target: str) -> None:
            # Only the scheme and host are kept: the path of a real-looking URL may itself name a customer.
            parts = urlsplit(target if '://' in target else f'https://{target}')
            record({'time': time.time(), 'method': self.command, 'blocked': f'{parts.scheme}://{parts.hostname}'})
            self._reply(403)

        def do_CONNECT(self) -> None:  # an https delivery to a non-local host, sent through the proxy
            self._block(self.path)

        def _serve(self) -> None:
            if self.path.startswith(('http://', 'https://')):  # an http delivery to a non-local host
                self._block(self.path)
                return
            raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
            signature = self.headers.get('webhook-signature')
            signature_ok = None
            if signature is not None:
                signature_ok = any(
                    hmac.compare_digest(hmac.new(k.encode(), raw, hashlib.sha256).hexdigest(), signature) for k in keys
                )
            status, headers = 200, {}
            if m := re.fullmatch(r'/status/(\d{3})', self.path):
                status = int(m.group(1))
                if 300 <= status < 400:
                    headers['Location'] = '/moved'
            elif self.path == '/slow':
                time.sleep(args.slow_seconds)
            elif m := re.fullmatch(r'/flaky/(\d+)/([\w-]+)', self.path):
                with lock:
                    flaky_counts[m.group(2)] = seen = flaky_counts.get(m.group(2), 0) + 1
                status = 503 if seen <= int(m.group(1)) else 200
            try:
                body = json.loads(raw) if raw else None
            except ValueError:
                body = raw.decode(errors='replace')
            record(
                {
                    'time': time.time(),
                    'method': self.command,
                    'path': self.path,
                    'user_agent': self.headers.get('User-Agent'),
                    'content_type': self.headers.get('Content-Type'),
                    'signature_ok': signature_ok,
                    'status': status,
                    'body': body,
                }
            )
            self._reply(status, headers)

        do_GET = do_POST = do_PUT = do_PATCH = do_DELETE = _serve

        def log_message(self, format: str, *log_args) -> None:
            print(format % log_args, flush=True)

    ThreadingHTTPServer(('127.0.0.1', args.port), Handler).serve_forever()


if __name__ == '__main__':
    main()
