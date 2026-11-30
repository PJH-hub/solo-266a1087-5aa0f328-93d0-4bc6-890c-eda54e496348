#!/usr/bin/env python3
"""Generate sample backup data plus a matching manifest.

Usage::

    python scripts/make_sample_data.py --root sample

Creates ``sample/manifest.json``, ``sample/local/<restore-point>/`` (the near
store) and ``sample/origin/<restore-point>/`` (the offsite source).  Blocks are
deterministic pseudo-random bytes; by default some near blocks are deliberately
missing and some are corrupt so that restore falls back to the origin, which
has every block intact.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
from pathlib import Path

DEFAULT_RESTORE_POINTS = {
    "rp-daily-2026-11-29": {
        "description": "Daily full backup, 2026-11-29",
        "blocks": 8,
        "block_size": 4096,
        "missing": [2, 5],
        "corrupt_local": [3],
    },
    "rp-weekly-2026-11-24": {
        "description": "Weekly archive, week 48",
        "blocks": 5,
        "block_size": 8192,
        "missing": [0],
        "corrupt_local": [],
    },
}


def make_block(seed: str, index: int, size: int) -> bytes:
    rng = random.Random(f"{seed}:{index}")
    return rng.randbytes(size)


def build(root: Path, points: dict[str, dict]) -> dict:
    local_root = root / "local"
    origin_root = root / "origin"
    manifest = {"version": 1, "restore_points": []}

    for point_id, cfg in points.items():
        block_size = int(cfg.get("block_size", 4096))
        count = int(cfg.get("blocks", 8))
        blocks = []
        for index in range(count):
            data = make_block(point_id, index, block_size)
            filename = f"{index:06d}.blk"
            target_dirs = [origin_root / point_id]
            if index not in cfg.get("missing", []):
                target_dirs.append(local_root / point_id)
            for directory in target_dirs:
                directory.mkdir(parents=True, exist_ok=True)
                body = bytearray(data)
                if directory == local_root / point_id and index in cfg.get(
                    "corrupt_local", []
                ):
                    body[0] ^= 0xFF
                (directory / filename).write_bytes(body)
            blocks.append(
                {
                    "index": index,
                    "length": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "file": filename,
                }
            )
        manifest["restore_points"].append(
            {
                "id": point_id,
                "description": cfg.get("description", ""),
                "blocks": blocks,
            }
        )

    manifest_path = root / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("sample"))
    parser.add_argument(
        "--no-local-faults",
        action="store_true",
        help="keep the near store complete and consistent",
    )
    args = parser.parse_args()

    points = json.loads(json.dumps(DEFAULT_RESTORE_POINTS))
    if args.no_local_faults:
        for cfg in points.values():
            cfg["missing"] = []
            cfg["corrupt_local"] = []
    manifest = build(args.root, points)
    print(
        f"wrote {args.root/ 'manifest.json'} with {len(manifest['restore_points'])} "
        f"restore points"
    )


if __name__ == "__main__":
    main()
