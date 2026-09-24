#!/usr/bin/env python3
"""Bounded local config/lifecycle checks; preserve every fixture under scratch/."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import selectors
import signal
import socket
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
DEMO = ROOT / 'target/debug/stratum-demo'
ADMIN = ROOT / 'target/debug/stratum-admin'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def snapshot(root):
    if not root.exists():
        return None
    result = {}
    for path in sorted(root.rglob('*')):
        name = str(path.relative_to(root))
        result[name] = ('link', os.readlink(path)) if path.is_symlink() else (
            ('dir',) if path.is_dir() else ('file', digest(path)))
    return result


def run(args, timeout=10):
    result = subprocess.run([str(a) for a in args], cwd=ROOT, capture_output=True,
                            text=True, timeout=timeout)
    print(json.dumps({'command': [str(a) for a in args], 'returncode': result.returncode,
                      'stdout': result.stdout, 'stderr': result.stderr}), flush=True)
    return result


def request(port, method, path, body=b''):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=8)
    try:
        conn.request(method, path, body, {'X-Stratum-Demo': '1'})
        reply = conn.getresponse()
        data = reply.read(1 << 20)
        return reply.status, json.loads(data)
    finally:
        conn.close()


def stop(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGKILL)
    process.wait(timeout=10)


def start(data):
    process = subprocess.Popen([str(DEMO), '--data-dir', str(data), '--port', '0'],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               start_new_session=True)
    try:
        deadline = time.monotonic() + 10
        received = bytearray()
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while b'\n' not in received:
                left = deadline - time.monotonic()
                if left <= 0 or not selector.select(left):
                    raise TimeoutError('readiness deadline 10s')
                block = os.read(process.stdout.fileno(), 4096)
                if not block:
                    raise AssertionError(process.stderr.read(8192).decode())
                received.extend(block)
                assert len(received) <= 4096, 'startup output bound'
        line = received.decode().strip()
        print(line, flush=True)
        assert 'ready http://127.0.0.1:' in line, line
        return process, int(line.split('http://127.0.0.1:')[1].split()[0])
    except BaseException:
        stop(process)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rehearsal', action='store_true', help='include same-build offline backup/restore')
    args = parser.parse_args()
    (ROOT / 'scratch').mkdir(exist_ok=True)
    case = Path(tempfile.mkdtemp(prefix='compat-', dir=ROOT / 'scratch'))
    checks = []
    print(json.dumps({'fixture': str(case), 'platform': platform.platform(),
                      'demo_sha256': digest(DEMO), 'seed': 'fixed keys k, deleted, rollback'}), flush=True)

    def check(name, value):
        assert value, name
        checks.append(name)
        print('PASS', name, flush=True)

    def refused(name, data, extra):
        before = snapshot(data)
        result = run([DEMO, '--data-dir', data, *extra])
        check(name, result.returncode != 0 and snapshot(data) == before)

    data = case / 'original'
    p = None
    try:
        p, port = start(data)
        code, value = request(port, 'PUT', '/v1/kv/6b', b'preserved-original')
        check('durable setup', code == 200 and value['durable'])
        request(port, 'PUT', '/v1/kv/64656c65746564', b'old')
        request(port, 'DELETE', '/v1/kv/64656c65746564')
        check('setup flush installs real table', request(port, 'POST', '/v1/flush')[1]['installed_delta'] == 1)
        check('second live owner rejected', run([DEMO, '--data-dir', data, '--port', '0']).returncode != 0)
        check('shutdown acknowledged', request(port, 'POST', '/v1/shutdown')[0] == 200)
        check('shutdown releases process', p.wait(timeout=10) == 0)
        invalid = [
            ('port overflow', ['--port', '65536']),
            ('port negative', ['--port', '-1']),
            ('port missing', ['--port']),
            ('duplicate port', ['--port', '0', '--port', '0']),
            ('duplicate root', ['--data-dir', str(case / 'must-not-create')]),
            ('duplicate origin', ['--allow-origin', 'http://localhost:5173', '--allow-origin', 'http://localhost:5173']),
            ('unknown option', ['--bind', '0.0.0.0']),
            ('origin external', ['--allow-origin', 'http://example.com:80']),
            ('origin wildcard', ['--allow-origin', '*']),
            ('origin https', ['--allow-origin', 'https://localhost:5173']),
            ('origin zero', ['--allow-origin', 'http://localhost:0']),
            ('origin path', ['--allow-origin', 'http://localhost:5173/path']),
        ]
        for index, (name, extra) in enumerate(invalid):
            refused(name + ' absent unchanged', case / f'absent-{index}', extra)
            refused(name + ' existing unchanged', data, extra)
        check('duplicate alternate root absent', not (case / 'must-not-create').exists())
        with socket.socket() as occupied:
            occupied.bind(('127.0.0.1', 0))
            occupied.listen(1)
            taken = str(occupied.getsockname()[1])
            refused('occupied port absent unchanged', case / 'occupied-new', ['--port', taken])
            refused('occupied port existing unchanged', data, ['--port', taken])
        check('missing root refused', run([DEMO, '--port', '0']).returncode != 0)
        refused('relative path refused', Path('scratch') / case.name / 'relative', ['--port', '0'])
        refused('parent traversal refused', case / '..' / case.name / 'traversal', ['--port', '0'])
        unknown = case / 'unmarked'
        unknown.mkdir()
        (unknown / 'sentinel').write_bytes(b'never adopt or delete')
        refused('unmarked root preserved', unknown, ['--port', '0'])
        link = case / 'root-link'
        link.symlink_to(data, target_is_directory=True)
        before = snapshot(data)
        refused('symlink root refused', link, ['--port', '0'])
        check('symlink target preserved', snapshot(data) == before)
        p, port = start(data)
        check('reopen same durable value', request(port, 'GET', '/v1/kv/6b')[1]['value_hex'] == b'preserved-original'.hex())
        check('reopen tombstone', request(port, 'GET', '/v1/kv/64656c65746564')[0] == 404)
        # Model an acknowledged write followed by abrupt termination, not a power cut.
        check('pre-kill durable write', request(port, 'PUT', '/v1/kv/726f6c6c6261636b', b'before-kill')[0] == 200)
        stop(p)
        p, port = start(data)
        check('killed owner lock released and acknowledged write recovered', request(port, 'GET', '/v1/kv/726f6c6c6261636b')[1]['value_hex'] == b'before-kill'.hex())
        request(port, 'POST', '/v1/shutdown')
        check('recovered clean shutdown', p.wait(timeout=10) == 0)
        if args.rehearsal:
            print(json.dumps({'admin_sha256': digest(ADMIN), 'qualification': 'same-build only'}), flush=True)
            original = snapshot(data)
            backup = case / 'backup'
            check('offline inspect', run([ADMIN, 'inspect', data / 'db']).returncode == 0)
            check('backup original', run([ADMIN, 'backup', data / 'db', backup]).returncode == 0)
            # Container is new, exact public demo marker wraps restored engine child.
            restored = case / 'restored'
            restored.mkdir()
            (restored / 'STRATUM-DEMO').write_bytes(b'STRATUM-DEMO-v1\n')
            check('restore fresh db', run([ADMIN, 'restore', backup, restored / 'db']).returncode == 0)
            frozen_backup = snapshot(backup)
            p, port = start(restored)
            check('restored value', request(port, 'GET', '/v1/kv/6b')[1]['value_hex'] == b'preserved-original'.hex())
            check('restored tombstone', request(port, 'GET', '/v1/kv/64656c65746564')[0] == 404)
            sequence = request(port, 'GET', '/v1/stats')[1]['snapshot']['last_sequence']
            code, mutation = request(port, 'PUT', '/v1/kv/6b', b'copy-only')
            check('mutate restored copy with advancing sequence', code == 200 and mutation['sequence'] > sequence)
            request(port, 'POST', '/v1/shutdown')
            check('copy shutdown', p.wait(timeout=10) == 0)
            p, port = start(restored)
            check('copy mutation survives reopen', request(port, 'GET', '/v1/kv/6b')[1]['value_hex'] == b'copy-only'.hex())
            request(port, 'POST', '/v1/shutdown')
            p.wait(timeout=10)
            # Restore untouched backup to another fresh root, demonstrating rollback
            # discards copy-only post-backup writes, without overwriting any root.
            rollback = case / 'rollback'
            rollback.mkdir()
            (rollback / 'STRATUM-DEMO').write_bytes(b'STRATUM-DEMO-v1\n')
            check('rollback restore fresh db', run([ADMIN, 'restore', backup, rollback / 'db']).returncode == 0)
            p, port = start(rollback)
            check('rollback snapshot value', request(port, 'GET', '/v1/kv/6b')[1]['value_hex'] == b'preserved-original'.hex())
            request(port, 'POST', '/v1/shutdown')
            p.wait(timeout=10)
            check('original byte identities preserved', snapshot(data) == original)
            check('backup byte identities preserved', snapshot(backup) == frozen_backup)
        print(json.dumps({'passed': len(checks), 'fixture': str(case), 'checks': checks}), flush=True)
    finally:
        if p is not None:
            stop(p)

if __name__ == '__main__':
    main()
