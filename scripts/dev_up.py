#!/usr/bin/env python3
"""Run the restore API and a local offsite source together for development.

This is a convenience wrapper around two uvicorn servers.  In production use
``docker compose up --build``.  Both servers read their manifest at startup;
run ``scripts/make_sample_data.py`` first if ``data/`` is empty.
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, default=ROOT / "data")
    parser.add_argument("--api-port", type=int, default=8000)
    parser.add_argument("--origin-port", type=int, default=9000)
    parser.add_argument(
        "--budget-bytes", type=int, default=4 * 1024 * 1024, help="shared egress quota"
    )
    args = parser.parse_args()

    data_root = args.data_root.resolve()
    manifest = data_root / "manifest.json"
    if not manifest.is_file():
        print(
            f"missing {manifest}; run: python scripts/make_sample_data.py "
            f"--root {data_root}",
            file=sys.stderr,
        )
        return 2

    base_env = {
        **os.environ,
        "PYTHONPATH": str(ROOT),
        "GSB_MANIFEST_PATH": str(manifest),
    }
    origin_env = {**base_env, "GSB_ORIGIN_ROOT": str(data_root / "origin")}
    api_env = {
        **base_env,
        "GSB_NEAR_ROOT": str(data_root / "local"),
        "GSB_ORIGIN_BASE_URL": f"http://127.0.0.1:{args.origin_port}",
        "GSB_ORIGIN_BUDGET_BYTES": str(args.budget_bytes),
    }

    commands = [
        (
            "origin",
            [sys.executable, "-m", "uvicorn", "offsite.main:create_app", "--factory",
             "--host", "127.0.0.1", "--port", str(args.origin_port)],
            origin_env,
        ),
        (
            "restore-api",
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
             "--port", str(args.api_port)],
            api_env,
        ),
    ]

    processes: list[subprocess.Popen] = []
    for name, command, env in commands:
        print(f"[dev] starting {name}: {' '.join(command)}", flush=True)
        processes.append(subprocess.Popen(command, env=env, cwd=ROOT))

    def shutdown(*_args) -> None:
        for process in processes:
            if process.poll() is None:
                process.terminate()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    try:
        for process in processes:
            process.wait()
    finally:
        shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
