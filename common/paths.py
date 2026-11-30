"""Path and validation helpers shared by both services."""

from __future__ import annotations

from pathlib import Path

from .manifest import is_safe_component


def block_filename(index: int) -> str:
    return f"{index:06d}.blk"


def validate_restore_point(value: object) -> str:
    if not isinstance(value, str) or not is_safe_component(value):
        raise ValueError(
            "restore point must be 1-200 characters of letters, digits, '.', '_' or '-'"
        )
    return value


def resolve_within(root: Path, relative: str) -> Path:
    """Resolve ``relative`` under ``root`` and guarantee it stays there."""
    candidate = (root / relative).resolve()
    root_resolved = root.resolve()
    if candidate != root_resolved and root_resolved not in candidate.parents:
        raise ValueError("path escapes the data root")
    return candidate
