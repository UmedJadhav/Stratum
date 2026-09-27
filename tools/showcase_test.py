#!/usr/bin/env python3
"""Focused real-engine shop checks plus isolated lost-reply and HTTP boundaries."""
import importlib.util
import json
from pathlib import Path
import re
import signal
import socket
import tempfile
import time
import urllib.error
import urllib.request
from unittest.mock import patch

spec = importlib.util.spec_from_file_location('showcase', Path(__file__).with_name('showcase.py'))
showcase = importlib.util.module_from_spec(spec)
spec.loader.exec_module(showcase)
dev = showcase.dev


def control(url, action, profile=None):
    payload = dict(action=action)
    if profile:
        payload['profile'] = profile
    request = urllib.request.Request(url + '/showcase/control', data=json.dumps(payload).encode(),
                                     headers={'Content-Type':'application/json', 'X-Stratum-Demo':'1',
                                              'Origin':'http://127.0.0.1:5188'})
    with dev.HTTP.open(request, timeout=4) as response:
        return json.load(response)


def eventually(check, seconds=8):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.05)
    raise AssertionError('condition not met before deadline')


def raw(port, headers, body=b'', method='POST', path='/showcase/control'):
    with socket.create_connection(('127.0.0.1', port), timeout=4) as sock:
        text = f'{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n' + headers + '\r\n'
        sock.sendall(text.encode() + body)
        data = bytearray()
        while True:
            try:
                chunk = sock.recv(65536)
            except ConnectionResetError:
                # Early rejection may close with unread request bytes after its response.
                if not data:
                    raise
                break
            if not chunk:
                break
            data.extend(chunk)
        return int(bytes(data).split(b' ')[1])


def main():
    scratch = dev.ROOT / 'scratch'
    scratch.mkdir(exist_ok=True)
    root = showcase.container(None)
    assert (root/'SHOWCASE').read_text() == showcase.MARKER
    assert showcase.container(root) == root
    bad = Path(tempfile.mkdtemp(prefix='showcase-unmarked-', dir=scratch))
    try:
        showcase.container(bad)
        raise AssertionError('adopted unmarked data')
    except ValueError:
        assert not list(bad.iterdir())
    logs = root/'tests'
    logs.mkdir()
    processes = dev.Processes(logs)
    sidecar = None
    print(f'Retained test data/logs: {root}', flush=True)
    try:
        binary = dev.build_backend(processes)
        api = processes.start_backend(binary, root/'data', 0, 'http://127.0.0.1:5188', 30)
        traffic = showcase.Traffic(api)
        key = 'showcase/order/000'
        expected = traffic.value_for(key)
        assert traffic.perform('write', key)
        result = dev.success(dev.request(api+'/v1/kv/'+key.encode().hex()))
        assert bytes.fromhex(result['value_hex']) == expected
        assert traffic.perform('read', key)
        assert traffic.status()['records'][0]['value_hex'] == expected.hex()
        assert traffic.perform('delete', key)
        assert traffic.perform('read', key)
        assert traffic.status()['records'][0]['present'] is False
        for kind in ('order','cart','inventory'):
            current = f'showcase/{kind}/000'
            assert traffic.perform('write', current)
            value = traffic.records[current]['value_hex']
            assert dev.success(dev.request(api+'/v1/kv/'+current.encode().hex()))['value_hex'] == value
        print('PASS real shop order/cart/inventory bytes, durable ACKs, read/delete/missing', flush=True)
        # Simulate exactly one transport reply loss after a REAL durable apply.
        real_request = dev.request
        calls = []
        def lost_reply(url, method='GET', body=None, **kwargs):
            reply = real_request(url, method, body, **kwargs)
            calls.append(method)
            if method == 'PUT':
                raise TimeoutError('injected lost reply after real engine ACK')
            return reply
        with patch.object(dev, 'request', side_effect=lost_reply):
            assert not traffic.perform('write', key)
            assert calls == ['PUT']
            assert traffic.last_error['uncertain'] and not traffic.running
            operation, selected = traffic.choose()
            assert (operation, selected) == ('read', key)
            assert traffic.perform(operation, selected)
            assert calls == ['PUT','GET'] and traffic.reconcile is None
        assert any(row['outcome'] == 'Uncertain' for row in traffic.status()['history'])
        print('PASS injected lost reply: real apply once, paused uncertainty, read reconciliation, no mutation retry', flush=True)
        sidecar, log = processes.start('sidecar', [dev.sys.executable, str(Path(__file__).with_name('showcase.py')),
                                                  '--serve','--api',api,'--origin','http://127.0.0.1:5188'])
        def ready():
            assert sidecar.poll() is None, log.read_text()
            match = re.search(r'showcase ready (http://127\.0\.0\.1:\d+)', log.read_text())
            return match[1] if match else None
        url = eventually(ready, 15)
        port = int(url.rsplit(':',1)[1])
        initial = dev.request(url+'/showcase/status')
        assert initial['source']=='real_engine' and not initial['running'] and len(initial['records'])==48
        total = initial['operations']['total']
        assert dev.request(url+'/showcase/status')['operations']['total']==total
        assert control(url,'step','steady')['profile']=='steady'
        state = eventually(lambda: (s if (s:=dev.request(url+'/showcase/status'))['operations']['total'] > total and not s['busy'] else None))
        assert state['operations']['total']==total+1
        for profile in showcase.PROFILES:
            assert control(url,'start',profile)['running']
            time.sleep(.35)
            assert control(url,'pause')['running'] is False
            eventually(lambda: not dev.request(url+'/showcase/status')['busy'])
        headers = 'Content-Type: application/json\r\nX-Stratum-Demo: 1\r\n'
        body = b'{"action":"start"}'
        assert raw(port, 'Content-Length: 18\r\n', body) == 403
        assert raw(port, headers+'Origin: http://evil.invalid\r\nContent-Length: 18\r\n', body) == 403
        assert raw(port, headers+'Content-Length: 5000\r\n') == 413
        assert raw(port, headers+'Transfer-Encoding: chunked\r\n') == 400
        assert raw(port, headers+'X-Stratum-Demo: 1\r\n') == 400
        duplicate=b'{"action":"start","action":"pause"}'
        assert raw(port, headers+f'Content-Length: {len(duplicate)}\r\n', duplicate)==400
        invalid=b'{"action":"destroy"}'
        assert raw(port, headers+f'Content-Length: {len(invalid)}\r\n', invalid)==400
        assert raw(port, '', method='GET', path='/showcase/status?x=1')==404
        print('PASS real sidecar paused bootstrap, status reads without engine calls, asynchronous step, four profiles, fail-closed HTTP controls', flush=True)
        state=dev.request(url+'/showcase/status')
        assert len(state['history']) <= 120 and len(state['records']) == 48
        assert all(row['latency_ms'] >= 0 for row in state['history'])
        kept=dev.success(dev.request(api+'/v1/kv/'+key.encode().hex()))['value_hex']
        processes.signal_group(sidecar, signal.SIGTERM)
        assert sidecar.wait(timeout=8)==0
        processes.cleanup()
        assert processes.shutdown_ok
        processes=dev.Processes(logs)
        api=processes.start_backend(binary,root/'data',0,'http://127.0.0.1:5188',30)
        assert dev.success(dev.request(api+'/v1/kv/'+key.encode().hex()))['value_hex']==kept
        print('PASS traffic stopped before engine; graceful shutdown and exact bytes recovered on same root', flush=True)
    finally:
        if sidecar is not None and sidecar.poll() is None:
            processes.signal_group(sidecar,signal.SIGTERM)
            sidecar.wait(timeout=8)
        processes.cleanup()
    assert processes.shutdown_ok


if __name__=='__main__':
    main()
