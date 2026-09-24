#!/usr/bin/env python3
"""Run existing exact format fixtures; no invented historical binary qualification."""
import json
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CASES = [
    ('stratum-format', '--test', 'codec', 'independent_python_zlib_golden_bytes'),
    ('stratum-format', '--test', 'codec', 'semantic_header_errors_are_distinct_even_with_valid_header_crc'),
    ('stratum-table', '--test', 'tables', 'independent_python_golden_exact_bytes_and_reader'),
    ('stratum-table', '--test', 'tables', 'repaired_footer_rejects_magic_version_reserved_extreme_lengths_and_counts'),
    ('stratum-table', '--test', 'bloom', 'v1_fallback_v2_missing_optional_empty_and_count_policy'),
    ('stratum-engine', '--lib', None, 'catalog::independent_fixture::python_fixture_matches_rust_bytes'),
    ('stratum-engine', '--lib', None, 'catalog::catalog_v2_tests::v2_independent_fixture_and_level_validation'),
    ('stratum-engine', '--test', 'compaction', 'v1_arbitrary_sequence_order_and_older_wal_survive_catalog_upgrade'),
    ('stratum-protocol', '--lib', None, 'tests::bounds_and_shape_before_payload'),
]
for package, target, name, test in CASES:
    cmd = ['cargo', 'test', '--offline', '-p', package, target]
    if name:
        cmd.append(name)
    cmd += [test, '--', '--exact']
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=120)
    print(json.dumps({'command': cmd, 'returncode': result.returncode,
                      'stdout': result.stdout, 'stderr': result.stderr}), flush=True)
    assert result.returncode == 0 and '1 passed; 0 failed' in result.stdout, test
print(json.dumps({'passed': len(CASES), 'scope': 'current decoder fixtures, not cross-binary upgrade'}))
