"""Runtime configuration for the restore API and the offsite source.

Everything is driven by environment variables so the same image can run in
Docker Compose, in CI, or directly with uvicorn.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

DEFAULT_MANIFEST = "/data/manifest.json"
DEFAULT_NEAR_ROOT = "/data/local"
DEFAULT_ORIGIN_URL = "http://127.0.0.1:9000"
DEFAULT_BUDGET_BYTES = 4 * 1024 * 1024
DEFAULT_TIMEOUT_SECONDS = 30.0


class ConfigError(ValueError):
    """Raised for invalid environment configuration."""


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def _env_int(name: str, default: int, *, minimum: int = 0) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw, 10)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_float(name: str, default: float, *, minimum: float = 0.0) -> float:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def _validated_http_url(name: str, value: str) -> str:
    parsed = urlsplit(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ConfigError(f"{name} must be an http(s) URL, got {value!r}")
    return value.rstrip("/")


@dataclass(frozen=True, slots=True)
class Settings:
    manifest_path: Path = Path(DEFAULT_MANIFEST)
    near_root: Path = Path(DEFAULT_NEAR_ROOT)
    origin_base_url: str = DEFAULT_ORIGIN_URL
    origin_budget_bytes: int = DEFAULT_BUDGET_BYTES
    origin_timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            manifest_path=Path(_env("GSB_MANIFEST_PATH", DEFAULT_MANIFEST)),
            near_root=Path(_env("GSB_NEAR_ROOT", DEFAULT_NEAR_ROOT)),
            origin_base_url=_validated_http_url(
                "GSB_ORIGIN_BASE_URL", _env("GSB_ORIGIN_BASE_URL", DEFAULT_ORIGIN_URL)
            ),
            origin_budget_bytes=_env_int(
                "GSB_ORIGIN_BUDGET_BYTES", DEFAULT_BUDGET_BYTES
            ),
            origin_timeout_seconds=_env_float(
                "GSB_ORIGIN_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS, minimum=0.1
            ),
        )
