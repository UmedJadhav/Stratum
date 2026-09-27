#!/usr/bin/env python3
"""Real gateway/engine smoke; native by default, no Docker daemon required."""
import argparse
import http.client
import json
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def request(number, method, path, body=None, headers=None):
    connection = http.client.HTTPConnection('127.0.0.1', number, timeout=20)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=ROOT / 'target/debug/stratum-demo')
    parser.add_argument('--assets', type=Path, default=ROOT / 'ui/dist')
    args = parser.parse_args()
    scratch = ROOT / 'scratch'
    scratch.mkdir(exist_ok=True)
    case = Path(tempfile.mkdtemp(prefix='oss-container-', dir=scratch))
    public, backend = port(), port()
    origin = f'http://127.0.0.1:{public}'
    command = [sys.executable, str(ROOT / 'tools/container.py'), '--backend', str(args.binary.resolve()),
               '--backend-port', str(backend), '--listen', '127.0.0.1', '--port', str(public),
               '--public-port', str(public), '--data-dir', str(case / 'demo'), '--assets', str(args.assets.resolve())]
    active = None

    def launch(label):
        nonlocal active
        with (case / f'{label}.log').open('wb') as log:
            active = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if active.poll() is not None:
                raise AssertionError((case / f'{label}.log').read_text())
            try:
                status, body = request(public, 'GET', '/v1/health')
                if status == 200 and json.loads(body)['ready']:
                    return
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(.1)
        raise AssertionError('readiness timeout')

    try:
        launch('first')
        assert request(public, 'GET', '/')[0] == 200
        assert request(public, 'GET', '/assets/nonexistent.js')[0] == 404
        assert request(public, 'GET', '/%2e%2e/Cargo.toml')[0] == 403
        assert request(public, 'GET', '/v1/health', headers={'Host': 'attacker.invalid'})[0] == 403
        assert request(public, 'PUT', '/v1/kv/61', b'value')[0] == 403
        headers = {'X-Stratum-Demo': '1', 'Origin': origin}
        assert request(public, 'PUT', '/v1/kv/61', b'bad', {**headers, 'Origin': 'http://attacker.invalid'})[0] == 403
        assert request(public, 'PUT', '/v1/kv/61', b'x' * 65537, headers)[0] == 413
        assert request(public, 'POST', '/v1/seed', b'', headers)[0] == 200
        key, value = b'oss/recovery'.hex(), b'actual durable bytes' + bytes([0, 255])
        status, body = request(public, 'PUT', '/v1/kv/' + key, value, headers)
        assert status == 200 and json.loads(body)['durable'] is True
        assert json.loads(request(public, 'GET', '/v1/kv/' + key)[1])['value_hex'] == value.hex()
        assert request(public, 'POST', '/v1/flush', b'', headers)[0] == 200
        assert request(public, 'POST', '/v1/reset', b'', headers)[0] == 200
        assert json.loads(request(public, 'GET', '/v1/kv/' + key)[1])['value_hex'] == value.hex()
        active.send_signal(signal.SIGTERM)
        assert active.wait(timeout=40) == 0
        active = None
        launch('reopen')
        assert json.loads(request(public, 'GET', '/v1/kv/' + key)[1])['value_hex'] == value.hex()
        assert request(public, 'DELETE', '/v1/kv/' + key, b'', headers)[0] == 200
        assert request(public, 'GET', '/v1/kv/' + key)[0] == 404
        assert request(public, 'POST', '/v1/shutdown', b'', headers)[0] == 200
        assert active.wait(timeout=40) == 0
        active = None
        unknown = case / 'unmarked'
        unknown.mkdir()
        refused = command.copy()
        refused[refused.index('--data-dir') + 1] = str(unknown)
        result = subprocess.run(refused, capture_output=True, text=True, timeout=15)
        assert result.returncode != 0 and not list(unknown.iterdir())
        print('PASS real static/proxy health, explicit seed, byte CRUD, flush, scoped reset, SIGTERM drain, reopen, delete, API shutdown, unmarked refusal')
        print('PASS Host/Origin/mutation-header, oversized body, traversal, missing asset checks')
        print(f'Logs and database retained: {case}')
    finally:
        if active is not None and active.poll() is None:
            active.send_signal(signal.SIGTERM)
            active.wait(timeout=45)


if __name__ == '__main__':
    main()
