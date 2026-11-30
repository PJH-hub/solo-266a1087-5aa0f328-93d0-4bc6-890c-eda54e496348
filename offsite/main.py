"""Local stand-in for the offsite backup source.

Serves the same ``<restore-point>/<NNNNNN>.blk`` layout as the restore API's
near store, so compose can point it at the sample data directory.  Optional
fault injection lets operators rehearse broken-stream and bad-checksum
handling; it is only honoured when ``GSB_ORIGIN_ALLOW_FAULTS=1``.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import AsyncIterator, Literal, cast

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, StreamingResponse

from common.manifest import BackupManifest, load_manifest
from common.paths import resolve_within

FaultMode = Literal["truncate", "corrupt"]

STREAM_CHUNK = 64 * 1024


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name, "")
    if raw == "":
        return default
    try:
        return max(0, int(raw, 10))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name, "")
    if raw == "":
        return default
    try:
        return max(0.0, float(raw))
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status, content={"error": {"code": code, "message": message}}
    )


def _parse_default_fault(raw: str) -> tuple[str | None, int]:
    """Parse ``corrupt`` or ``truncate:<bytes>``; anything else is ignored."""
    value = raw.strip().lower()
    if value == "corrupt":
        return "corrupt", 0
    if value.startswith("truncate:"):
        try:
            cut_after = int(value.split(":", 1)[1], 10)
        except ValueError:
            return None, 0
        return "truncate", max(0, cut_after)
    return None, 0


def create_app(
    *,
    root: Path | None = None,
    manifest: BackupManifest | None = None,
    rate_bytes_per_sec: int | None = None,
    delay_seconds: float | None = None,
    allow_faults: bool | None = None,
    default_fault: str | None = None,
) -> FastAPI:
    """Build the origin app.

    Arguments default to the ``GSB_ORIGIN_*`` environment variables; the
    explicit arguments exist for tests.  ``default_fault`` (env
    ``GSB_ORIGIN_FAULT``) applies a fault to every block request, which lets
    operators drill broken-data handling through the restore API even though
    the API never forwards the query parameters.
    """
    if root is None:
        root = Path(os.environ.get("GSB_ORIGIN_ROOT", "/data/origin"))
    if manifest is None:
        manifest = load_manifest(
            os.environ.get("GSB_MANIFEST_PATH", "/data/manifest.json")
        )
    if rate_bytes_per_sec is None:
        rate_bytes_per_sec = _env_int("GSB_ORIGIN_RATE_BYTES_PER_SEC", 0)
    if delay_seconds is None:
        delay_seconds = _env_float("GSB_ORIGIN_DELAY_SECONDS", 0.0)
    if allow_faults is None:
        allow_faults = os.environ.get("GSB_ORIGIN_ALLOW_FAULTS", "0") == "1"
    if default_fault is None:
        default_fault = os.environ.get("GSB_ORIGIN_FAULT", "")
    env_fault, env_cut_after = _parse_default_fault(default_fault)

    app = FastAPI(title="GSB Offsite Block Source", version="1.0.0")
    app.state.manifest = manifest

    @app.get("/healthz")
    async def healthz() -> dict[str, object]:
        return {
            "status": "ok",
            "role": "origin",
            "restore_points": len(manifest.restore_points),
            "fault_injection": allow_faults,
            "default_fault": default_fault or None,
        }

    @app.get(
        "/restore-points/{restore_point}/blocks/{block_index}",
        response_model=None,
    )
    async def get_block(
        restore_point: str,
        block_index: int,
        request: Request,
        fault: FaultMode | None = Query(default=None),
        cut_after: int = Query(default=0, ge=0),
    ) -> StreamingResponse | JSONResponse:
        try:
            spec = manifest.require_block(restore_point, block_index)
        except KeyError:
            return _error(
                404,
                "block_not_found",
                f"no block {block_index} for restore point {restore_point!r}",
            )

        try:
            path = resolve_within(root, f"{restore_point}/{spec.filename}")
            data = path.read_bytes()
        except (OSError, ValueError):
            return _error(
                404,
                "block_unavailable",
                f"origin has no file for block {block_index}",
            )
        if len(data) != spec.length:
            return _error(
                500,
                "origin_block_size_mismatch",
                "origin file does not match the manifest",
            )

        if allow_faults and fault is not None:
            effective_fault: FaultMode | None = fault
            effective_cut_after = cut_after
        else:
            effective_fault = cast("FaultMode | None", env_fault)
            effective_cut_after = (
                env_cut_after if effective_fault == "truncate" else cut_after
            )

        async def stream() -> AsyncIterator[bytes]:
            payload = bytearray(data)
            if effective_fault == "corrupt" and payload:
                payload[-1] ^= 0xFF

            delivered = 0
            for offset in range(0, len(payload), STREAM_CHUNK):
                piece = bytes(payload[offset : offset + STREAM_CHUNK])
                if effective_fault == "truncate" and effective_cut_after:
                    allowed = max(0, effective_cut_after - delivered)
                    if allowed:
                        yield piece[:allowed]
                    # End the HTTP body early without declaring a length, so
                    # the client observes a broken stream (short read).
                    return
                yield piece
                delivered += len(piece)
                if offset + STREAM_CHUNK < len(payload):
                    if rate_bytes_per_sec:
                        await asyncio.sleep(len(piece) / rate_bytes_per_sec)
                    elif delay_seconds:
                        await asyncio.sleep(delay_seconds)

        truncated = effective_fault == "truncate" and effective_cut_after > 0
        headers = {"X-Block-Sha256": spec.sha256}
        if not truncated:
            # A truncated stream must not announce the full length: the server
            # needs to be able to close early.
            headers["Content-Length"] = str(len(data))
        return StreamingResponse(
            stream(), media_type="application/octet-stream", headers=headers
        )

    return app
