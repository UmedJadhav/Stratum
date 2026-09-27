#!/usr/bin/env python3
"""Real local shop traffic and native Stratum preview launcher (stdlib only)."""
import argparse
from collections import deque
from datetime import datetime, timezone
import importlib.util
import json
import math
import os
from pathlib import Path
import random
import re
import shlex
import signal
import socket
import socketserver
import sys
import tempfile
import threading
import time
import urllib.error
from urllib.parse import urlsplit

_spec = importlib.util.spec_from_file_location('stratum_dev', Path(__file__).with_name('dev.py'))
dev = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(dev)
PROFILES = ('steady', 'burst', 'read-heavy', 'churn')
MARKER = 'STRATUM-SHOWCASE-v1\n'


def local_url(value):
    parsed = urlsplit(value)
    if (parsed.scheme != 'http' or parsed.hostname != '127.0.0.1' or not parsed.port
            or parsed.username or parsed.password or parsed.path not in ('', '/')
            or parsed.query or parsed.fragment):
        raise ValueError('expected exact http://127.0.0.1:PORT origin')
    return value.rstrip('/')


class Traffic:
    def __init__(self, api):
        self.api = local_url(api)
        self.lock = threading.Condition()
        self.running = False
        self.busy = False
        self.pending_step = False
        self.stopping = False
        self.profile = 'steady'
        self.started = time.monotonic()
        self.started_at = datetime.now(timezone.utc).isoformat()
        self.history = deque(maxlen=120)
        self.ticks = deque(maxlen=256)
        self.operations = dict(total=0, reads=0, writes=0, deletes=0, errors=0, uncertain=0)
        self.records = {}
        for kind in ('order', 'cart', 'inventory'):
            for slot in range(16):
                key = f'showcase/{kind}/{slot:03d}'
                self.records[key] = dict(key=key, key_hex=key.encode().hex(), kind=kind,
                                         present=None, value=None, value_hex=None, value_bytes=None)
        self.last_error = None
        self.reconcile = None
        self.rng = random.Random(20261004)
        self.worker = None

    def bootstrap(self):
        # Read existing catalog; never seed or rewrite data on startup.
        for key in self.records:
            if not self.perform('read', key):
                break
            time.sleep(.1)

    def start_worker(self):
        self.worker = threading.Thread(target=self.work, name='shop-traffic', daemon=True)
        self.worker.start()

    def stop(self):
        with self.lock:
            self.stopping = True
            self.running = False
            self.pending_step = False
            self.lock.notify_all()
        if self.worker:
            self.worker.join(timeout=6)
            if self.worker.is_alive():
                print('Traffic outcome UNKNOWN: in-flight request did not finish before shutdown', flush=True)

    def control(self, action, profile=None):
        with self.lock:
            if profile is not None:
                if not isinstance(profile, str) or profile not in PROFILES:
                    raise ValueError('unknown profile')
            if action not in ('start', 'pause', 'step'):
                raise ValueError('unknown action')
            if action == 'step' and (self.running or self.busy or self.pending_step):
                raise RuntimeError('pause and wait for the active operation before stepping')
            if profile:
                self.profile = profile
            if action == 'start':
                self.running = True
            elif action == 'pause':
                self.running = False
                self.pending_step = False
            else:
                self.pending_step = True
            self.lock.notify_all()
        return self.status()

    def status(self):
        with self.lock:
            now = time.monotonic()
            elapsed = now - self.started
            window = min(10.0, max(.001, elapsed))
            rate = sum(t >= now - window for t in self.ticks) / window
            samples = [item['latency_ms'] for item in self.history]
            ordered = sorted(samples)
            result = dict(schema_version=1, source='real_engine', application='local_shop',
                          running=self.running, busy=self.busy or self.pending_step,
                          profile=self.profile, backend_url=self.api, started_at=self.started_at,
                          elapsed_seconds=round(elapsed, 3), operations=dict(self.operations),
                          rates=dict(window_seconds=round(window, 3), operations_per_second=round(rate, 3)),
                          latency=dict(last_ms=samples[-1] if samples else None,
                                       mean_ms=round(sum(samples)/len(samples), 3) if samples else None,
                                       p95_ms=ordered[math.ceil(.95*len(ordered))-1] if ordered else None,
                                       scope='last_120_operations'), history=list(self.history),
                          records=list(self.records.values()), last_error=self.last_error,
                          limits=dict(records=48, history=120, max_rate_per_second=10, max_value_bytes=1024),
                          notes=['Measured HTTP round-trip latency; includes engine and local transport.',
                                 'Independent key operations, not multi-key transactions or replicated writes.'])
            # Detached snapshot: caller can serialize while worker updates catalog.
            return json.loads(json.dumps(result))

    def choose(self):
        if self.reconcile:
            return 'read', self.reconcile
        roll = self.rng.random()
        if self.profile == 'read-heavy':
            operation = 'read' if roll < .85 else 'write'
        elif self.profile == 'churn':
            operation = 'delete' if roll < .4 else ('write' if roll < .85 else 'read')
        else:
            operation = 'read' if roll < .4 else ('write' if roll < .95 else 'delete')
        kind = 'cart' if self.profile == 'churn' else self.rng.choice(('order', 'cart', 'inventory'))
        slot = self.rng.randrange(4 if self.rng.random() < .75 else 16)
        key = f'showcase/{kind}/{slot:03d}'
        # Refresh unknown state before constructing an update after reopen/error.
        if self.records[key]['present'] is None:
            operation = 'read'
        return operation, key

    def value_for(self, key):
        record = self.records[key]
        previous = record['value'] if isinstance(record['value'], dict) else {}
        version = previous.get('version', 0)
        version = version + 1 if type(version) is int and 0 <= version < 10**12 else 1
        slot = int(key.rsplit('/', 1)[1])
        kind = record['kind']
        value = dict(kind=kind, id=slot, version=version)
        if kind == 'order':
            value.update(customer=f'customer-{slot % 8:02d}', sku=f'sku-{slot % 16:03d}',
                         quantity=1 + version % 4, total_cents=1299 * (1 + version % 4),
                         state=('placed', 'paid', 'packed', 'shipped')[version % 4])
        elif kind == 'cart':
            value.update(customer=f'customer-{slot:02d}', items=[dict(sku=f'sku-{slot:03d}', quantity=1 + version % 3)])
        else:
            value.update(sku=f'sku-{slot:03d}', available=20 + (slot * 7 + version) % 80,
                         warehouse='local-01', price_cents=1299 + slot * 100)
        return json.dumps(value, separators=(',', ':'), sort_keys=True).encode()

    def perform(self, operation, key):
        with self.lock:
            body = self.value_for(key) if operation == 'write' else None
        method = dict(read='GET', write='PUT', delete='DELETE')[operation]
        begin = time.monotonic()
        error = None
        uncertain = False
        reply = None
        raw = None
        outcome = 'Failure'
        try:
            try:
                reply = dev.request(self.api + '/v1/kv/' + key.encode().hex(), method, body, timeout=4)
            except urllib.error.HTTPError as failure:
                reply = json.loads(failure.read(8192))
            outcome = reply.get('status')
            if outcome == 'NotFound' and operation == 'read':
                raw = None
            elif outcome == 'Success':
                if operation == 'read':
                    raw = bytes.fromhex(reply['value_hex'])
                    if len(raw) > 1024 or reply.get('value_bytes') != len(raw):
                        raise ValueError('catalog value exceeds application bound or has invalid byte count')
                else:
                    if reply.get('durable') is not True or type(reply.get('sequence')) is not int:
                        raise ValueError('mutation reply lacks a durable sequence')
                    raw = body if operation == 'write' else None
            else:
                uncertain = operation != 'read' and outcome != 'Rejected'
                raise ValueError(str(reply.get('error', 'engine did not return success')))
        except Exception as failure:
            error = str(failure)[:512]
            # Lost/malformed mutation replies cannot establish rejection before apply.
            if operation != 'read' and (reply is None or outcome not in ('Rejected',)):
                uncertain = True
            outcome = str(outcome or 'Failure')
        end = time.monotonic()
        with self.lock:
            self.operations['total'] += 1
            self.operations[dict(read='reads', write='writes', delete='deletes')[operation]] += 1
            if error:
                self.operations['errors'] += 1
                self.operations['uncertain'] += int(uncertain)
                self.last_error = dict(message=error, uncertain=uncertain, key=key, operation=operation)
                self.running = False
                self.pending_step = False
                self.reconcile = key
                self.records[key].update(present=None, value=None, value_hex=None, value_bytes=None)
            else:
                value = None
                if raw is not None:
                    try:
                        value = json.loads(raw)
                    except (ValueError, UnicodeDecodeError):
                        pass
                self.records[key].update(present=raw is not None, value=value,
                                         value_hex=raw.hex() if raw is not None else None,
                                         value_bytes=len(raw) if raw is not None else None)
                if self.reconcile == key:
                    self.reconcile = None
                    self.last_error = None
            self.ticks.append(end)
            self.history.append(dict(elapsed_seconds=round(end-self.started, 3), operation=operation,
                                     key=key, latency_ms=round((end-begin)*1000, 3),
                                     outcome='Uncertain' if uncertain else outcome,
                                     durable=reply.get('durable') if reply and not error else None,
                                     sequence=str(reply['sequence']) if reply and 'sequence' in reply else None,
                                     error=error))
        return error is None

    def work(self):
        next_at = 0.0
        while True:
            with self.lock:
                while not self.stopping:
                    now = time.monotonic()
                    if (self.pending_step or self.running) and now >= next_at:
                        break
                    delay = max(.01, next_at - now) if self.running or self.pending_step else None
                    self.lock.wait(delay)
                if self.stopping:
                    return
                self.pending_step = False
                self.busy = True
                operation, key = self.choose()
            self.perform(operation, key)
            with self.lock:
                self.busy = False
                elapsed = time.monotonic() - self.started
                interval = {'steady': .5, 'read-heavy': .25, 'churn': 1/3,
                            'burst': .1 if elapsed % 10 < 2 else 1}[self.profile]
                next_at = time.monotonic() + interval
                self.lock.notify_all()


class BadRequest(Exception):
    def __init__(self, code, message):
        self.code, self.message = code, message


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON field')
        result[key] = value
    return result


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            code, body = self.respond()
        except BadRequest as error:
            code, body = error.code, dict(error=error.message)
        except (OSError, ValueError, UnicodeError) as error:
            code, body = 400, dict(error=str(error)[:160])
        encoded = json.dumps(body, separators=(',', ':'), allow_nan=False).encode()
        try:
            self.request.settimeout(2)
            self.request.sendall(f'HTTP/1.1 {code} Result\r\nContent-Type: application/json\r\nContent-Length: {len(encoded)}\r\nConnection: close\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\n\r\n'.encode() + encoded)
        except OSError:
            pass  # A control reply can be lost; control actions themselves never retry writes.

    def respond(self):
        deadline = time.monotonic() + 3
        header = bytearray()
        while not header.endswith(b'\r\n\r\n'):
            if len(header) >= 8192:
                raise BadRequest(431, 'header limit')
            self.request.settimeout(max(.001, deadline-time.monotonic()))
            if time.monotonic() >= deadline:
                raise BadRequest(408, 'request deadline')
            byte = self.request.recv(1)
            if not byte:
                raise BadRequest(400, 'incomplete header')
            header.extend(byte)
        lines = header.decode('ascii').split('\r\n')
        if len(lines[0]) > 1024:
            raise BadRequest(400, 'request line limit')
        parts = lines[0].split(' ')
        if len(parts) != 3 or parts[2] != 'HTTP/1.1':
            raise BadRequest(400, 'invalid request line')
        method, target, _ = parts
        headers = {}
        if len(lines[1:-2]) > 32:
            raise BadRequest(431, 'header count limit')
        for line in lines[1:-2]:
            name, separator, value = line.partition(':')
            if not separator or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name):
                raise BadRequest(400, 'invalid header')
            if any(ord(c) < 32 or ord(c) == 127 for c in value):
                raise BadRequest(400, 'invalid header value')
            name, value = name.lower(), value.strip()
            if name in headers:
                raise BadRequest(400, 'duplicate header')
            headers[name] = value
        if headers.get('host') != f'127.0.0.1:{self.server.server_address[1]}':
            raise BadRequest(403, 'Host rejected')
        if ('origin' in headers and headers['origin'] != self.server.origin) or headers.get('sec-fetch-site') == 'cross-site':
            raise BadRequest(403, 'Origin rejected')
        if any(name in headers for name in ('transfer-encoding', 'expect', 'content-encoding')):
            raise BadRequest(400, 'unsupported framing')
        length = headers.get('content-length', '0')
        if not re.fullmatch('[0-9]{1,6}', length):
            raise BadRequest(400, 'invalid body length')
        length = int(length)
        if length > 4096:
            raise BadRequest(413, 'body limit')
        if method == 'GET' and target == '/showcase/status' and length == 0:
            return 200, self.server.traffic.status()
        if target not in ('/showcase/status', '/showcase/control'):
            raise BadRequest(404, 'unknown path')
        if method != 'POST' or target != '/showcase/control':
            raise BadRequest(405, 'unsupported method')
        if headers.get('x-stratum-demo') != '1':
            raise BadRequest(403, 'mutation header required')
        if headers.get('content-type') != 'application/json':
            raise BadRequest(400, 'application/json required')
        body = bytearray()
        while len(body) < length:
            self.request.settimeout(max(.001, deadline-time.monotonic()))
            if time.monotonic() >= deadline:
                raise BadRequest(408, 'request deadline')
            part = self.request.recv(length-len(body))
            if not part:
                raise BadRequest(400, 'incomplete body')
            body.extend(part)
        control = json.loads(body, object_pairs_hook=unique_object)
        if (not isinstance(control, dict) or set(control) - {'action', 'profile'}
                or not isinstance(control.get('action'), str)
                or ('profile' in control and not isinstance(control['profile'], str))):
            raise BadRequest(400, 'invalid control object')
        try:
            return 200, self.server.traffic.control(control['action'], control.get('profile'))
        except RuntimeError as error:
            raise BadRequest(409, str(error)) from None


class Server(socketserver.TCPServer):
    allow_reuse_address = False
    request_queue_size = 8


def serve(api, port, origin):
    traffic = Traffic(api)
    with Server(('127.0.0.1', port), Handler) as server:
        server.origin = local_url(origin)
        server.traffic = traffic
        server.timeout = .2
        stopped = threading.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: stopped.set())
        traffic.bootstrap()
        traffic.start_worker()
        print(f'showcase ready http://127.0.0.1:{server.server_address[1]}', flush=True)
        try:
            while not stopped.is_set():
                server.handle_request()
        finally:
            traffic.stop()


def container(path):
    if path is None:
        scratch = dev.ROOT / 'scratch'
        scratch.mkdir(exist_ok=True)
        path = Path(tempfile.mkdtemp(prefix='live-showcase-', dir=scratch))
        (path / 'SHOWCASE').write_text(MARKER)
    else:
        if not path.is_absolute() or path.is_symlink():
            raise ValueError('--data-dir must be an absolute dedicated showcase container')
        if path.exists():
            marker = path / 'SHOWCASE'
            if marker.is_symlink() or not marker.is_file() or marker.read_text() != MARKER:
                raise ValueError('existing directory lacks exact showcase marker; not adopted')
        else:
            path.mkdir(mode=0o700)
            (path / 'SHOWCASE').write_text(MARKER)
    if (path / 'data').is_symlink():
        raise ValueError('symlink data child refused')
    return path


def launch(args):
    replica = dev.replica_options(args.replica_cluster, args.replica_peers)
    for name in ('cargo', 'node', 'pnpm'):
        if not dev.shutil.which(name):
            raise ValueError(f'missing {name} on PATH; provide Rust1.98.0, Node>=22.12 and pnpm11.19.0')
    with socket.socket() as probe:
        # Match the frontend listener: allow same-port reopen after TIME_WAIT,
        # while an existing listening process still makes bind fail.
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind(('127.0.0.1', args.ui_port))
    root = container(args.data_dir)
    logs = Path(tempfile.mkdtemp(prefix='run-', dir=root))
    processes = dev.Processes(logs)
    print(f'Showcase data: {root}\nLogs: {logs}', flush=True)
    def stop(*_):
        raise KeyboardInterrupt
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    sidecar = None
    try:
        binary = dev.build_backend(processes)
        dev.prepare_ui(processes)
        origin = f'http://127.0.0.1:{args.ui_port}'
        api = processes.start_backend(binary, root / 'data', 0, origin, 30, replica)
        sidecar, log = processes.start('showcase', [sys.executable, str(Path(__file__).resolve()), '--serve',
                                                  '--api', api, '--origin', origin])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if sidecar.poll() is not None:
                raise dev.LaunchError(f'sidecar exited; inspect {log}')
            match = re.search(r'^showcase ready (http://127\.0\.0\.1:\d+)$', log.read_text()[:65536], re.M)
            if match:
                showcase = match[1]
                break
            time.sleep(.1)
        else:
            raise dev.LaunchError(f'sidecar readiness timeout; inspect {log}')
        env = dict(os.environ, STRATUM_API=api, STRATUM_SHOWCASE=showcase)
        processes.run('ui-build', ['pnpm', 'run', 'build'], cwd=dev.UI, env=env)
        frontend, _ = processes.start('frontend', ['pnpm','exec','vite','preview','--host','127.0.0.1',
                                                   '--port',str(args.ui_port),'--strictPort'], cwd=dev.UI, env=env)
        dev.wait_frontend(frontend, processes.backend, origin, 30)
        # Require real sidecar proxy integration; do not announce a partial product.
        status = dev.request(origin + '/showcase/status', origin=origin)
        if status.get('source') != 'real_engine':
            raise dev.LaunchError('Vite /showcase proxy missing or incorrect; UI integration required')
        print(f'Live showcase ready {origin}\nAPI: {api}\nTraffic app: {showcase}\nTraffic paused; start/step explicitly. Ctrl-C preserves data.', flush=True)
        while processes.backend.poll() != 0:
            for name, process in (('backend', processes.backend), ('showcase', sidecar), ('frontend', frontend)):
                if process.poll() is not None:
                    raise dev.LaunchError(f'{name} exited ({process.returncode}); logs: {logs}')
            time.sleep(.25)
    except KeyboardInterrupt:
        print('Stopping traffic, then owned engine/UI…', flush=True)
    finally:
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        # Stop traffic before shutting down its engine. Never signal replica peers.
        if sidecar is not None and sidecar.poll() is None:
            processes.signal_group(sidecar, signal.SIGTERM)
            try:
                sidecar.wait(timeout=8)
            except dev.subprocess.TimeoutExpired:
                print('Traffic shutdown UNKNOWN; forcing owned sidecar termination', flush=True)
                processes.signal_group(sidecar, signal.SIGKILL)
                sidecar.wait(timeout=2)
        processes.cleanup()
        print('Restart: ' + shlex.join([sys.executable, str(Path(__file__).resolve()), '--data-dir', str(root),
                                       '--ui-port', str(args.ui_port), *replica]), flush=True)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 0 if processes.shutdown_ok or processes.api_completed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, help='dedicated marked showcase container; printed for reuse')
    parser.add_argument('--ui-port', type=dev.port, default=5188)
    parser.add_argument('--replica-cluster')
    parser.add_argument('--replica-peers')
    parser.add_argument('--serve', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--api', help=argparse.SUPPRESS)
    parser.add_argument('--origin', help=argparse.SUPPRESS)
    parser.add_argument('--port', type=dev.port, default=0, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.serve:
        if not args.api or not args.origin:
            parser.error('sidecar requires --api and --origin')
        serve(args.api, args.port, args.origin)
        return 0
    if not args.ui_port:
        parser.error('--ui-port must be nonzero')
    return launch(args)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as error:
        print(f'Showcase: {error}', file=sys.stderr)
        sys.exit(1)
