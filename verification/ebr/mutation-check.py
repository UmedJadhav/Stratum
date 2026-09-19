#!/usr/bin/env python3
"""Mutate one advancement check in a disposable actual-algorithm harness."""
from pathlib import Path
import subprocess
import tempfile
root = Path(__file__).resolve().parents[2]
core = (root/'crates/stratum-ebr/src/ebr.rs').read_text()
harness = (root/'verification/ebr/src/lib.rs').read_text()
needle = 'p.pinned.is_some_and(|e| e != s.epoch)'
assert core.count(needle) == 1
scratch = root/'scratch'
scratch.mkdir(exist_ok=True)
with tempfile.TemporaryDirectory(prefix='ebr-mutant-', dir=scratch) as temp:
    out = Path(temp)
    (out/'src').mkdir()
    lock = (root/'verification/ebr/Cargo.lock').read_text().replace('name = "stratum-ebr-verification"', 'name = "ebr-mutant"').replace('version = "0.1.0"', 'version = "0.0.0"')
    (out/'Cargo.lock').write_text(lock)
    (out/'Cargo.toml').write_text('[package]\nname="ebr-mutant"\nversion="0.0.0"\nedition="2024"\n[workspace]\n[dependencies]\nloom="=0.7.2"\n')
    (out/'src/ebr.rs').write_text(core.replace(needle, 'p.pinned.is_some_and(|e| e != s.epoch && false)'))
    (out/'src/lib.rs').write_text(harness.replace('../../../crates/stratum-ebr/src/ebr.rs', 'ebr.rs').replace('fn paused_reader_two_bags_exit_and_slot_reuse() {', 'fn paused_reader_two_bags_exit_and_slot_reuse() { std::panic::set_hook(Box::new(|info| { eprintln!("{info}"); std::process::exit(86); }));'))
    result = subprocess.run(['cargo','test','--locked','--offline','--manifest-path',str(out/'Cargo.toml'),'paused_reader_two_bags_exit_and_slot_reuse','--','--test-threads=1','--nocapture'],cwd=root,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    print('Mutation: disable old pinned epoch veto; actual production algorithm copy')
    print(result.stdout)
    assert result.returncode != 0, 'NEGATIVE CONTROL MISSED: mutant passed'
    assert result.returncode == 86 and 'currently reading from cell' in result.stdout, 'Failure was not tracked payload lifetime race'
    print('NEGATIVE CONTROL PASS: tracked payload destruction overlaps a live read')
