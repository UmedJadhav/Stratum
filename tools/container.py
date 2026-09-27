#!/usr/bin/env python3
"""Local container gateway and child owner. See docs/operations/docker.md."""
import argparse
import http.client
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import mimetypes
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from urllib.parse import unquote, urlsplit


def backend_request(port, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=15)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        payload = response.read(4 * 1024 * 1024 + 1)
        if len(payload) > 4 * 1024 * 1024:
            raise ValueError('backend response exceeds gateway ceiling')
        return response.status, payload
    finally:
        connection.close()


def ready(port):
    try:
        status, body = backend_request(port, 'GET', '/v1/health')
        return status == 200 and json.loads(body).get('ready') is True
    except (OSError, ValueError, http.client.HTTPException):
        return False


class Gateway(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.0'

    def setup(self):
        super().setup()
        self.connection.settimeout(3)

    def reply(self, status, body, content_type='application/json'):
        self.send_response(status)
        self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        if self.command != 'HEAD':
            self.wfile.write(body)

    def reject(self, status, message):
        self.reply(status, json.dumps({'status': 'Rejected', 'error': message}).encode())

    def handle_request(self):
        origin = self.server.origin
        if self.headers.get_all('Host') != [urlsplit(origin).netloc]:
            return self.reject(403, 'use the printed 127.0.0.1 URL')
        if len(self.headers) > 32 or sum(len(k) + len(v) + 4 for k, v in self.headers.items()) > 8192:
            return self.reject(431, 'headers exceed local gateway bounds')
        if any(len(self.headers.get_all(k)) != 1 for k in self.headers.keys()):
            return self.reject(400, 'duplicate headers')
        if self.headers.get('Origin') not in (None, origin) or self.headers.get('Sec-Fetch-Site') == 'cross-site':
            return self.reject(403, 'cross-origin access refused')
        if len(self.path) > 1024 or not self.path.startswith('/') or self.path.startswith('//'):
            return self.reject(400, 'invalid request target')
        if 'Transfer-Encoding' in self.headers or 'Expect' in self.headers:
            return self.reject(400, 'chunking and Expect are unsupported')
        length = self.headers.get('Content-Length', '0')
        if not length.isascii() or not length.isdecimal() or len(length) > 10:
            return self.reject(400, 'invalid Content-Length')
        length = int(length)
        if length > 65536:
            return self.reject(413, 'value exceeds 65536 bytes')
        if self.command != 'PUT' and length:
            return self.reject(400, 'only PUT accepts a body')
        if self.path.startswith('/v1/'):
            if self.command not in ('GET', 'PUT', 'DELETE', 'POST'):
                return self.reject(405, 'unsupported API method')
            headers = {k: v for k, v in self.headers.items()
                       if k.lower() not in ('host', 'connection', 'content-length')}
            body = self.rfile.read(length)
            if len(body) != length:
                return self.reject(400, 'incomplete body')
            try:
                status, payload = backend_request(self.server.backend_port, self.command, self.path, body, headers)
            except (OSError, ValueError, http.client.HTTPException):
                # Never retry: an unsuccessful proxy reply can hide a durable write.
                return self.reply(502, b'{"status":"Indeterminate","error":"backend reply lost; inspect before retry"}')
            return self.reply(status, payload)
        if self.command not in ('GET', 'HEAD'):
            return self.reject(405, 'static assets are read-only')
        path = unquote(urlsplit(self.path).path)
        candidate = (self.server.assets / path.lstrip('/')).resolve()
        if not candidate.is_relative_to(self.server.assets):
            return self.reject(403, 'asset path escapes root')
        if candidate.is_dir():
            candidate = candidate / 'index.html'
        if not candidate.is_file():
            if Path(path).suffix:
                return self.reject(404, 'asset not found')
            candidate = self.server.assets / 'index.html'
        if not candidate.is_file() or candidate.stat().st_size > 8 * 1024 * 1024:
            return self.reject(404, 'asset unavailable')
        self.reply(200, candidate.read_bytes(), mimetypes.guess_type(str(candidate))[0] or 'application/octet-stream')

    do_GET = do_HEAD = do_PUT = do_POST = do_DELETE = handle_request

    def handle_expect_100(self):
        self.reject(400, 'Expect unsupported')
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--healthcheck', action='store_true')
    parser.add_argument('--backend', default='/usr/local/bin/stratum-demo')
    parser.add_argument('--backend-port', type=int, default=7878)
    parser.add_argument('--listen', default='0.0.0.0')
    parser.add_argument('--port', type=int, default=8080)
    parser.add_argument('--data-dir', default='/data/demo')
    parser.add_argument('--assets', type=Path, default=Path('/opt/stratum/ui'))
    parser.add_argument('--public-port', type=int, default=int(os.environ.get('STRATUM_HTTP_PORT', '5173')))
    args = parser.parse_args()
    if args.healthcheck:
        return 0 if ready(args.backend_port) else 1
    origin = f'http://127.0.0.1:{args.public_port}'
    # Reserve the public listener before opening writable storage.
    server = HTTPServer((args.listen, args.port), Gateway)
    server.timeout = .2
    server.origin = origin
    server.backend_port = args.backend_port
    server.assets = args.assets.resolve()
    child = None
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    result = 0
    try:
        child = subprocess.Popen([args.backend, '--data-dir', args.data_dir,
                                  '--port', str(args.backend_port), '--allow-origin', origin])
        deadline = time.monotonic() + 60
        while not stopping and child.poll() is None and not ready(args.backend_port):
            if time.monotonic() >= deadline:
                raise RuntimeError('backend readiness timeout; data retained')
            time.sleep(.1)
        if child.poll() is not None:
            raise RuntimeError(f'backend exited during startup: {child.returncode}')
        if not stopping:
            print(f'Stratum container ready {origin} data={args.data_dir}; explicit seed only', flush=True)
        while not stopping and child.poll() is None:
            server.handle_request()
        if child.poll() is not None:
            result = child.returncode
    except (OSError, RuntimeError) as error:
        print(str(error), file=sys.stderr, flush=True)
        result = 1
    finally:
        server.server_close()
        if child is not None and child.poll() is None:
            try:
                status, body = backend_request(args.backend_port, 'POST', '/v1/shutdown', b'', {'X-Stratum-Demo': '1'})
                if status != 200 or json.loads(body).get('shutdown') is not True:
                    result = 1
                child.wait(timeout=30)
            except (OSError, ValueError, http.client.HTTPException, subprocess.TimeoutExpired):
                print('Orderly shutdown unconfirmed; retaining data for recovery', file=sys.stderr, flush=True)
                child.terminate()
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                result = 1
            if child.returncode:
                result = 1
    return result


if __name__ == '__main__':
    sys.exit(main())
