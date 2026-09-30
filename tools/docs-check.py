#!/usr/bin/env python3
"""Read-only local link checks for project documentation."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
NAMES = ['README.md', 'ARCHITECTURE.md', 'docs/operations/docker.md',
         'docs/operations/backup-restore.md', 'docs/operations/troubleshooting.md']
errors = []
for name in NAMES:
    file = ROOT / name
    if not file.is_file():
        errors.append('missing ' + name)
        continue
    for target in re.findall(r'(?<!!)\[[^\]]+\]\(([^)]+)\)', file.read_text()):
        target = target.split('#')[0]
        if not target or '://' in target or target.startswith('mailto:'):
            continue
        if not (file.parent / target).exists():
            errors.append(name + ': broken link ' + target)
if errors:
    for error in errors:
        print(error, file=sys.stderr)
    sys.exit(1)
print(f'PASS {len(NAMES)} documents: all local links valid')
