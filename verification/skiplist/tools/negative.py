#!/usr/bin/env python3
"""Mutate a private source copy, require Loom failure, rerun unchanged source."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
root = Path(__file__).resolve().parents[3]
harness = root / 'verification/skiplist'
source = root / 'crates/stratum-skiplist/src/skiplist.rs'
text = source.read_text()
needle = '.compare_exchange(next, raw, Ordering::AcqRel, Ordering::Acquire)'
assert text.count(needle) == 1
(root / 'scratch').mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(prefix='skiplist-negative-', dir=root / 'scratch') as tmp:
    tmp = Path(tmp)
    (tmp / 'src').mkdir()
    shutil.copy(harness / 'Cargo.toml', tmp)
    shutil.copy(harness / 'Cargo.lock', tmp)
    mutant = tmp / 'src/skiplist.rs'
    mutant.write_text(text.replace(needle, '.compare_exchange(next, raw, Ordering::Relaxed, Ordering::Relaxed)'))
    harness_text = (harness / 'src/lib.rs').read_text()
    (tmp / 'src/lib.rs').write_text(harness_text.replace('../../../crates/stratum-skiplist/src/skiplist.rs', 'skiplist.rs'))
    env = dict(os.environ, CARGO_TARGET_DIR=str(harness / 'target'))
    command = ['cargo', '+1.98.0', 'test', '--locked', '--offline', '--manifest-path', str(tmp / 'Cargo.toml'), 'publication_reader', '--', '--nocapture']
    print('MUTANT COMMAND', ' '.join(command), flush=True)
    result = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    print(result.stdout, flush=True)
    assert result.returncode == 101, result.returncode
    assert 'Causality violation' in result.stdout, 'must detect missing happens-before, not compilation or unrelated failure'
command = ['cargo', '+1.98.0', 'test', '--locked', '--offline', '--manifest-path', str(harness / 'Cargo.toml'), 'publication_reader', '--', '--nocapture']
print('ORIGINAL COMMAND', ' '.join(command), flush=True)
subprocess.run(command, check=True)
print('PASS: relaxed publication detected; original source unchanged and passes')
