#!/usr/bin/env python3
"""Run the bounded native three-process Raft-to-LSM replication scenario."""

import os
import pathlib
import subprocess


ROOT = pathlib.Path(__file__).resolve().parents[1]
environment = dict(os.environ)
environment.setdefault("CARGO_NET_OFFLINE", "true")
command = [
    "cargo",
    "test",
    "-p",
    "stratum-replicated",
    "--test",
    "process_network",
    "--locked",
    "--offline",
    "--",
    "--nocapture",
]
raise SystemExit(subprocess.run(command, cwd=ROOT, env=environment, check=False).returncode)
