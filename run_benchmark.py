#!/usr/bin/env python3
"""Run the connection-occupancy measurement and write reports/.

Usage:
    python3 run_benchmark.py

The per-run SQLite state databases live in a local temporary directory by
default (override with ``GENBRIDGE_BENCH_DIR``).  The connection ledger is the
measured artifact; keeping the persistence files off a slow/network-mounted
workspace directory (this environment mounts /workspace over 9p/DrvFs) keeps
SQLite commit tail latency out of the connection-timing numbers.  Durability
and restart recovery are covered by the unittest suite with real file databases.
"""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from bridge.benchmark import run_all  # noqa: E402
from bridge.report import write_reports  # noqa: E402


async def main() -> int:
    workdir = os.environ.get("GENBRIDGE_BENCH_DIR")
    if workdir:
        workdir = Path(workdir)
        workdir.mkdir(parents=True, exist_ok=True)
    else:
        workdir = Path(tempfile.mkdtemp(prefix="genbridge-bench-"))
    print(f"[benchmark] state DB workdir: {workdir}", flush=True)
    report = await run_all(workdir=workdir)
    paths = write_reports(report, ROOT / "reports")
    print("\n=== Measurement report written ===")
    print(f"JSON: {paths['json']}")
    print(f"MD  : {paths['markdown']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
