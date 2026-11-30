"""Backup manifest model and loader.

The manifest is the single source of truth for what a restore point contains:
every block's sequence number, exact byte length and SHA-256 digest.  Restore
requests are only allowed for blocks listed here, which also keeps user input
out of filesystem paths and upstream URLs.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,199}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class ManifestError(ValueError):
    """Raised when the on-disk manifest is missing or malformed."""


def is_safe_component(value: str) -> bool:
    return bool(_SAFE_COMPONENT.fullmatch(value)) and value not in {".", ".."}


def _as_int(value: Any, what: str) -> int:
    if isinstance(value, bool):
        raise ManifestError(f"{what} must be an integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ManifestError(f"{what} must be an integer") from exc
    if parsed < 0:
        raise ManifestError(f"{what} must be >= 0")
    return parsed


def _block_filename(raw: Any, index: int) -> str:
    if raw is None:
        return f"{index:06d}.blk"
    if not isinstance(raw, str):
        raise ManifestError("block filename must be a string")
    name = Path(raw)
    if name.name != raw or not is_safe_component(raw):
        raise ManifestError(
            f"block {index}: filename must be a plain, safe file name, got {raw!r}"
        )
    return raw


@dataclass(frozen=True, slots=True)
class BlockSpec:
    """One block of a restore point."""

    index: int
    length: int
    sha256: str
    filename: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "index": self.index,
            "length": self.length,
            "sha256": self.sha256,
            "file": self.filename,
        }


@dataclass(frozen=True, slots=True)
class RestorePoint:
    id: str
    description: str
    blocks: dict[int, BlockSpec] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "description": self.description,
            "blocks": [self.blocks[i].to_dict() for i in sorted(self.blocks)],
        }


@dataclass(frozen=True, slots=True)
class BackupManifest:
    version: int
    restore_points: dict[str, RestorePoint]
    source: str | None = None

    def require_restore_point(self, restore_point: str) -> RestorePoint:
        try:
            return self.restore_points[restore_point]
        except KeyError as exc:
            raise KeyError(f"unknown restore point: {restore_point}") from exc

    def require_block(self, restore_point: str, block_index: int) -> BlockSpec:
        point = self.require_restore_point(restore_point)
        try:
            return point.blocks[block_index]
        except KeyError as exc:
            raise KeyError(
                f"restore point {restore_point!r} has no block {block_index}"
            ) from exc

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "restore_points": [
                self.restore_points[key].to_dict()
                for key in sorted(self.restore_points)
            ],
        }


def _parse_restore_point(raw: Any) -> RestorePoint:
    if not isinstance(raw, dict):
        raise ManifestError("restore point must be an object")
    point_id = raw.get("id", raw.get("name"))
    if not isinstance(point_id, str) or not is_safe_component(point_id):
        raise ManifestError(f"invalid restore point id: {point_id!r}")
    description = raw.get("description", "")
    if not isinstance(description, str):
        raise ManifestError(f"{point_id}: description must be a string")

    raw_blocks = raw.get("blocks", [])
    blocks: dict[int, BlockSpec] = {}
    if isinstance(raw_blocks, dict):
        items = []
        for key, value in raw_blocks.items():
            if isinstance(value, dict):
                value = {**value, "index": value.get("index", key)}
            items.append(value)
    elif isinstance(raw_blocks, list):
        items = raw_blocks
    else:
        raise ManifestError(f"{point_id}: blocks must be a list or object")

    for item in items:
        if not isinstance(item, dict):
            raise ManifestError(f"{point_id}: each block must be an object")
        index = _as_int(item.get("index", item.get("block", item.get("id"))), "block index")
        length = _as_int(
            item.get("length", item.get("size", item.get("bytes"))), "block length"
        )
        digest_raw = item.get("sha256", item.get("sha-256", item.get("digest")))
        if not isinstance(digest_raw, str):
            raise ManifestError(f"{point_id} block {index}: sha256 is required")
        digest = digest_raw.lower()
        if digest.startswith("sha256:"):
            digest = digest[7:]
        if not _SHA256.fullmatch(digest):
            raise ManifestError(f"{point_id} block {index}: invalid sha256")
        filename = _block_filename(item.get("file", item.get("filename")), index)
        if index in blocks:
            raise ManifestError(f"{point_id}: duplicate block index {index}")
        blocks[index] = BlockSpec(
            index=index, length=length, sha256=digest, filename=filename
        )

    if not blocks:
        raise ManifestError(f"{point_id}: restore point has no blocks")
    return RestorePoint(id=point_id, description=description, blocks=blocks)


def parse_manifest(raw: Any, source: str | None = None) -> BackupManifest:
    if not isinstance(raw, dict):
        raise ManifestError("manifest root must be an object")
    version = _as_int(raw.get("version", 1), "manifest version")

    points_raw = raw.get("restore_points", raw.get("points"))
    if points_raw is None:
        raise ManifestError("manifest must contain restore_points")
    points: dict[str, RestorePoint] = {}
    if isinstance(points_raw, dict):
        iterable = []
        for key, value in points_raw.items():
            if isinstance(value, dict):
                value = {**value, "id": value.get("id", key)}
            iterable.append(value)
    elif isinstance(points_raw, list):
        iterable = points_raw
    else:
        raise ManifestError("restore_points must be a list or object")

    for item in iterable:
        point = _parse_restore_point(item)
        if point.id in points:
            raise ManifestError(f"duplicate restore point id: {point.id}")
        points[point.id] = point
    if not points:
        raise ManifestError("manifest has no restore points")
    return BackupManifest(version=version, restore_points=points, source=source)


def load_manifest(path: str | Path) -> BackupManifest:
    manifest_path = Path(path)
    try:
        raw_text = manifest_path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ManifestError(f"cannot read manifest {manifest_path}: {exc}") from exc
    try:
        raw = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise ManifestError(f"invalid JSON in manifest {manifest_path}: {exc}") from exc
    return parse_manifest(raw, source=str(manifest_path))
