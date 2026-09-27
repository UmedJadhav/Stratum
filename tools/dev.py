#!/usr/bin/env python3
"""Native local PoC launcher. Python standard library only; never deletes data."""
import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import shlex
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
UI = ROOT / 'ui'
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class LaunchError(Exception):
    pass


def say(message):
    print(message, flush=True)


def request(url, method='GET', body=None, origin=None, timeout=4):
    headers = {'X-Stratum-Demo': '1'} if method != 'GET' else {}
    if origin:
        headers['Origin'] = origin
    req = urllib.request.Request(url, data=body, method=method, headers=headers)
    with HTTP.open(req, timeout=timeout) as reply:
        return json.load(reply)


def success(reply):
    if reply.get('status') != 'Success':
        raise LaunchError(f'API did not confirm success: {reply}')
    return reply


class Processes:
    def __init__(self, logs):
        self.logs = logs
        self.owned = []
        self.backend = None
        self.api = None
        self.shutdown_ok = False
        self.api_completed = False

    def start(self, name, command, cwd=ROOT, env=None):
        path = self.logs / (name + '.log')
        with path.open('wb') as output:
            process = subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                       stdout=output, stderr=subprocess.STDOUT,
                                       start_new_session=True)
        self.owned.append((name, process))
        return process, path

    def run(self, name, command, cwd=ROOT, env=None, timeout=300):
        say(f'{name}… (log: {self.logs / (name + ".log")})')
        process, log = self.start(name, command, cwd, env)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            raise LaunchError(f'{name} exceeded {timeout}s; inspect {log}') from None
        if code:
            raise LaunchError(f'{name} exited {code}; inspect {log}')
        self.owned.remove((name, process))
        return log

    def start_backend(self, binary, data, port, origin, timeout, replica=()):
        self.backend, log = self.start('backend', backend_command(binary, data, port, origin, replica))
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.backend.poll() is not None:
                raise LaunchError(f'backend exited {self.backend.returncode}; inspect {log}')
            # Startup output is tiny; cap inspection even if a future backend becomes noisy.
            with log.open('rb') as stream:
                text = stream.read(65536).decode('utf-8', errors='replace')
            match = re.search(r'^stratum-demo ready (http://127\.0\.0\.1:\d+) ', text, re.M)
            if match:
                self.api = match.group(1)
                health = success(request(self.api + '/v1/health', timeout=min(4, timeout)))
                if health.get('ready') is not True:
                    raise LaunchError(f'backend is not ready: {health}')
                return self.api
            time.sleep(.1)
        raise LaunchError(f'backend ready line not received within {timeout}s; inspect {log}')

    def cleanup(self):
        if self.backend is not None:
            if self.api and self.backend.poll() == 0:
                self.api_completed = True
            if self.backend.poll() is None and self.api:
                try:
                    result = success(request(self.api + '/v1/shutdown', 'POST', b'', timeout=5))
                    self.backend.wait(timeout=5)
                    self.shutdown_ok = result.get('shutdown') is True and self.backend.returncode == 0
                except Exception as error:
                    say(f'Backend shutdown was not confirmed: {error}')
            if self.shutdown_ok:
                say('Backend shutdown confirmed; data retained.')
            elif self.api_completed:
                say('Backend exited normally after API shutdown; consult the API/UI response for the storage outcome. Data retained.')
            else:
                say('Backend outcome UNKNOWN: graceful shutdown was not confirmed; retain data and inspect on reopen. No mutation was retried.')
        # Signal only sessions created here, including children whose parent has exited.
        for _, process in reversed(self.owned):
            self.signal_group(process, signal.SIGTERM)
        deadline = time.monotonic() + 3
        for _, process in reversed(self.owned):
            try:
                process.wait(timeout=max(.01, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                pass
        for _, process in reversed(self.owned):
            self.signal_group(process, signal.SIGKILL)
            try:
                process.wait(timeout=1)
            except subprocess.TimeoutExpired:
                say(f'Owned process {process.pid} did not exit after KILL.')

    @staticmethod
    def signal_group(process, sig):
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            pass


def build_backend(processes):
    # rustup's plain cargo shim can auto-install a missing pinned toolchain.
    # `rustup run` without --install fails instead.
    prefix = ['rustup', 'run', '1.98.0'] if shutil.which('rustup') else []
    version = processes.run('rust-version', prefix + ['rustc', '--version'], timeout=10)
    if not version.read_text().startswith('rustc 1.98.0 '):
        raise LaunchError(f'Rust 1.98.0 is required; inspect {version}. No toolchain was installed.')
    log = processes.run('cargo-build', prefix + ['cargo', 'build', '--locked', '--offline',
                        '-p', 'stratum-demo', '--bin', 'stratum-demo', '--message-format=json'])
    for line in log.read_text().splitlines():
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if (item.get('reason') == 'compiler-artifact' and item.get('target', {}).get('name') == 'stratum-demo'
                and item.get('executable')):
            return Path(item['executable'])
    raise LaunchError(f'Cargo did not report the backend executable; inspect {log}')


def prepare_ui(processes):
    # Refresh only when dependencies are absent or the frozen inputs changed.
    digest = hashlib.sha256()
    for path in (UI / 'package.json', UI / 'pnpm-lock.yaml'):
        digest.update(path.read_bytes())
    fingerprint = digest.hexdigest()
    stamp = UI / 'node_modules' / '.stratum-dev-inputs'
    if (not (UI / 'node_modules' / '.bin' / 'vite').exists()
            or not stamp.exists() or stamp.read_text() != fingerprint):
        processes.run('pnpm-install', ['pnpm', 'install', '--frozen-lockfile'], cwd=UI)
        stamp.write_text(fingerprint)


def wait_frontend(process, backend, url, timeout):
    deadline = time.monotonic() + timeout
    last = 'no response'
    while time.monotonic() < deadline:
        if process.poll() is not None or backend.poll() is not None:
            raise LaunchError('A service exited during frontend startup; inspect retained logs.')
        try:
            with HTTP.open(url, timeout=1) as reply:
                html = reply.read(1024 * 1024)
                if reply.status != 200 or b'<html' not in html.lower():
                    raise LaunchError('Frontend did not return an HTML document')
            health = success(request(url + '/v1/health', origin=url, timeout=1))
            if health.get('ready') is True:
                return
            last = str(health)
        except Exception as error:
            last = str(error)
        time.sleep(.2)
    raise LaunchError(f'Frontend/proxy not ready within {timeout}s: {last}')


def port(value):
    value = int(value)
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError('port must be 0..65535')
    return value


def replica_options(cluster, peers):
    """Validate observation-only configuration without network or filesystem access."""
    if cluster is None and peers is None:
        return ()
    if cluster is None or peers is None:
        raise ValueError('--replica-cluster and --replica-peers must be supplied together')
    if not re.fullmatch(r'[0-9]+', cluster) or len(cluster.lstrip('0')) > 20 or int(cluster) > 2**64 - 1:
        raise ValueError('--replica-cluster must be an unsigned decimal u64')
    addresses = peers.split(',')
    if len(addresses) != 3:
        raise ValueError('--replica-peers requires exactly three distinct numeric loopback socket addresses')
    canonical = []
    for address in addresses:
        match = re.fullmatch(r'(?:\[([^\]]+)\]|([^:]+)):([0-9]+)', address)
        if match is None:
            raise ValueError('each replica peer must be numeric IP:PORT (IPv6 uses [IP]:PORT)')
        host = match[1] or match[2]
        if '%' in host:
            raise ValueError('replica peer scope IDs are unsupported')
        try:
            ip = ipaddress.ip_address(host)
        except ValueError:
            raise ValueError('replica peers require numeric loopback IP addresses, not hostnames') from None
        if not ip.is_loopback or (ip.version == 6) != (match[1] is not None):
            raise ValueError('replica peers require numeric loopback sockets; IPv6 must use brackets')
        if len(match[3].lstrip('0')) > 5 or not 1 <= int(match[3]) <= 65535:
            raise ValueError('replica peer ports must be 1..65535')
        normalized = f'[{ip}]:{int(match[3])}' if ip.version == 6 else f'{ip}:{int(match[3])}'
        if normalized in canonical:
            raise ValueError('replica peer socket addresses must be distinct')
        canonical.append(normalized)
    return ('--replica-cluster', str(int(cluster)), '--replica-peers', ','.join(canonical))


def backend_command(binary, data, port, origin, replica=()):
    return [str(binary), '--data-dir', str(data), '--port', str(port), '--allow-origin', origin, *replica]


def restart_command(data, mode, ui_port, replica=()):
    return [sys.executable, str(ROOT / 'tools' / 'dev.py'), '--data-dir', str(data),
            '--mode', mode, '--ui-port', str(ui_port), *replica]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', type=Path, help='dedicated absolute absent or marked demo root; never deleted')
    parser.add_argument('--api-port', type=port, default=0, help='loopback backend port (default: ephemeral)')
    parser.add_argument('--ui-port', type=port, default=5173)
    parser.add_argument('--mode', choices=('dev', 'preview'), default='dev')
    parser.add_argument('--seed', action='store_true', help='explicitly overwrite the eight reserved demo keys once')
    parser.add_argument('--startup-timeout', type=float, default=30)
    parser.add_argument('--replica-cluster', help='observation bridge cluster ID (unsigned decimal u64; requires --replica-peers)')
    parser.add_argument('--replica-peers', help='three numeric loopback IP:PORT sockets in member order; observation only')
    args = parser.parse_args(argv)
    try:
        replica = replica_options(args.replica_cluster, args.replica_peers)
    except ValueError as error:
        parser.error(str(error))
    if not 0 < args.startup_timeout <= 300 or args.ui_port == 0:
        parser.error('startup timeout must be >0 and <=300; UI port must be >0')
    if args.data_dir is not None and not args.data_dir.is_absolute():
        parser.error('--data-dir must be absolute')
    missing = [name for name in ('cargo', 'node', 'pnpm') if not shutil.which(name)]
    if missing:
        raise LaunchError('Missing executable(s) on PATH: ' + ', '.join(missing) +
                          '. Provide Rust 1.98.0, Node.js (UI package engines), and pnpm (UI packageManager). No global tools are installed by this launcher.')
    for name in ('package.json', 'pnpm-lock.yaml', 'vite.config.ts'):
        if not (UI / name).is_file():
            raise LaunchError(f'Missing ui/{name}; the React UI must be present before combined startup.')
    # Fail before touching storage if the requested UI endpoint is already occupied.
    with socket.socket() as probe:
        try:
            probe.bind(('127.0.0.1', args.ui_port))
        except OSError as error:
            raise LaunchError(f'UI port {args.ui_port} unavailable: {error}. Choose --ui-port; no existing service was stopped.') from None
    scratch = ROOT / 'scratch'
    scratch.mkdir(exist_ok=True)
    session = Path(tempfile.mkdtemp(prefix='stratum-dev-', dir=scratch))
    logs = session / 'logs'
    logs.mkdir()
    data = args.data_dir if args.data_dir is not None else session / 'data'
    say(f'Data: {data}\nLogs: {logs}\nRetained after exit; no automatic deletion or seeding.')
    processes = Processes(logs)
    interrupted = False
    failed = False
    def stop(_signum, _frame):
        raise KeyboardInterrupt
    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        binary = build_backend(processes)
        prepare_ui(processes)
        origin = f'http://127.0.0.1:{args.ui_port}'
        api = processes.start_backend(binary, data, args.api_port, origin, args.startup_timeout, replica)
        if args.seed:
            success(request(api + '/v1/seed', 'POST', b'', timeout=10))
            say('Explicit seed confirmed (eight reserved keys).')
        env = dict(os.environ, STRATUM_API=api)
        if args.mode == 'preview':
            processes.run('ui-build', ['pnpm', 'run', 'build'], cwd=UI, env=env)
        command = ['pnpm', 'exec', 'vite']
        if args.mode == 'preview':
            command.append('preview')
        command += ['--host', '127.0.0.1', '--port', str(args.ui_port), '--strictPort']
        frontend, _ = processes.start('frontend', command, cwd=UI, env=env)
        wait_frontend(frontend, processes.backend, origin, args.startup_timeout)
        say(f'Stratum ready {origin} API={api} mode={args.mode}\nPress Ctrl-C to shut down owned services and retain data.')
        while True:
            if processes.backend.poll() == 0:
                break
            for name, process in (('frontend', frontend), ('backend', processes.backend)):
                if process.poll() is not None:
                    raise LaunchError(f'{name} exited unexpectedly ({process.returncode}); inspect {logs}')
            time.sleep(.25)
    except KeyboardInterrupt:
        interrupted = True
        say('Stopping owned services…')
    except Exception:
        failed = True
        raise
    finally:
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        processes.cleanup()
        restart = restart_command(data, args.mode, args.ui_port, replica)
        say('Restart retained data (no reseed): ' + shlex.join(restart))
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    if interrupted and processes.backend is not None and not (processes.shutdown_ok or processes.api_completed):
        return 1
    return int(failed)


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception as error:
        print(f'Stratum launcher: {error}', file=sys.stderr)
        sys.exit(1)
