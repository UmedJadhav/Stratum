#!/usr/bin/env python3
"""Compile a disposable mutant without touching production or the real harness."""
from pathlib import Path
import subprocess
import tempfile
root = Path(__file__).resolve().parents[2]
core = (root / 'crates/stratum-queue/src/queue.rs').read_text()
harness = (root / 'verification/queue/src/lib.rs').read_text()
needle = 'slot.sequence.store(pos + 1, Ordering::Release);'
assert core.count(needle) == 1
scratch = root / 'scratch'
scratch.mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(prefix='queue-mutant-', dir=scratch) as temp:
    out = Path(temp)
    (out/'src').mkdir()
    (out/'Cargo.toml').write_text('[package]\nname="queue-mutant"\nversion="0.0.0"\nedition="2024"\n[workspace]\n[dependencies]\nloom="=0.7.2"\n')
    (out/'src/queue.rs').write_text(core.replace(needle, 'slot.sequence.store(pos + 1, Ordering::Relaxed);'))
    (out/'src/lib.rs').write_text(harness.replace('../../../crates/stratum-queue/src/queue.rs', 'queue.rs'))
    result = subprocess.run(['cargo','test','--offline','--manifest-path',str(out/'Cargo.toml'),'two_producers_two_consumers_exact_ledger','--','--test-threads=1'],text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    print('Mutation: publication Release -> Relaxed; isolated temporary source copy')
    print(result.stdout)
    assert result.returncode != 0, 'NEGATIVE CONTROL MISSED: mutant passed'
    assert 'Causality violation' in result.stdout, 'Failure was not the expected tracked payload race'
    print('NEGATIVE CONTROL PASS: Loom detected missing publication ordering')
