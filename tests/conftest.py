"""Sample backup data, a real origin HTTP server, and an API app factory."""

from __future__ import annotations

import asyncio
import hashlib
import json
import socket
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

from app.config import Settings
from app.main import create_app
from common.manifest import BackupManifest, load_manifest

BLOCK_SIZE = 1024


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def make_bytes(seed: str, size: int = BLOCK_SIZE) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < size:
        out.extend(hashlib.sha256(f"{seed}:{counter}".encode()).digest())
        counter += 1
    return bytes(out[:size])


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@dataclass
class SampleData:
    root: Path
    manifest_path: Path
    local_root: Path
    origin_root: Path
    blocks: dict[tuple[str, int], bytes]
    manifest: BackupManifest

    def spec(self, restore_point: str, index: int):
        return self.manifest.require_block(restore_point, index)

    def local_path(self, restore_point: str, index: int) -> Path:
        return self.local_root / restore_point / f"{index:06d}.blk"

    def origin_path(self, restore_point: str, index: int) -> Path:
        return self.origin_root / restore_point / f"{index:06d}.blk"


def build_sample(root: Path, points: dict[str, dict]) -> SampleData:
    local_root = root / "local"
    origin_root = root / "origin"
    blocks: dict[tuple[str, int], bytes] = {}
    manifest_points = []
    for point_id, cfg in points.items():
        specs = []
        for index in range(cfg["blocks"]):
            data = make_bytes(f"{point_id}:{index}", cfg.get("size", BLOCK_SIZE))
            blocks[(point_id, index)] = data
            if index not in cfg.get("missing_local", set()):
                target = local_root / point_id
                target.mkdir(parents=True, exist_ok=True)
                body = data
                if index in cfg.get("corrupt_local", set()):
                    body = bytes([data[0] ^ 0xFF]) + data[1:]
                (target / f"{index:06d}.blk").write_bytes(body)
            if index not in cfg.get("missing_origin", set()):
                target = origin_root / point_id
                target.mkdir(parents=True, exist_ok=True)
                (target / f"{index:06d}.blk").write_bytes(data)
            specs.append(
                {
                    "index": index,
                    "length": len(data),
                    "sha256": sha256_hex(data),
                    "file": f"{index:06d}.blk",
                }
            )
        manifest_points.append(
            {"id": point_id, "description": cfg.get("description", ""), "blocks": specs}
        )

    manifest_path = root / "manifest.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps({"version": 1, "restore_points": manifest_points}), encoding="utf-8"
    )
    return SampleData(
        root=root,
        manifest_path=manifest_path,
        local_root=local_root,
        origin_root=origin_root,
        blocks=blocks,
        manifest=load_manifest(manifest_path),
    )


@pytest.fixture
def sample(tmp_path: Path) -> SampleData:
    return build_sample(
        tmp_path / "data",
        {
            "rp-main": {
                "blocks": 4,
                "missing_local": {1, 2},
                "missing_origin": set(),
            },
            "rp-all-local": {"blocks": 2},
        },
    )


class RunningServer:
    """A real uvicorn server on 127.0.0.1, so disconnects are real."""

    def __init__(self, app, port: int) -> None:
        import uvicorn

        self.server = uvicorn.Server(
            uvicorn.Config(
                app,
                host="127.0.0.1",
                port=port,
                log_level="warning",
                access_log=False,
                lifespan="auto",
            )
        )
        self.port = port
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self.server._serve())  # type: ignore[attr-defined]
        for _ in range(1000):
            if self.server.started:
                return
            if self._task.done():
                self._task.result()
            await asyncio.sleep(0.01)
        raise RuntimeError("server did not start")

    async def stop(self) -> None:
        self.server.should_exit = True
        if self._task is not None:
            await self._task
            self._task = None

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


@pytest_asyncio.fixture
async def origin_server(sample: SampleData):
    from offsite.main import create_app as create_origin_app

    app = create_origin_app(root=sample.origin_root, manifest=sample.manifest)
    server = RunningServer(app, free_port())
    await server.start()
    try:
        yield server
    finally:
        await server.stop()


@dataclass
class ApiHandle:
    server: RunningServer
    settings: Settings
    sample: SampleData
    app: object

    @property
    def base_url(self) -> str:
        return self.server.base_url

    @property
    def port(self) -> int:
        return self.server.port

    @property
    def runtime(self):
        return self.app.state.runtime

    @property
    def ledger(self):
        return self.runtime.ledger

    def client(self, **kwargs) -> httpx.AsyncClient:
        return httpx.AsyncClient(base_url=self.base_url, timeout=30.0, **kwargs)


def make_api_server(
    sample: SampleData, origin_url: str, port: int, *, budget: int = 64 * 1024
) -> ApiHandle:
    settings = Settings(
        manifest_path=sample.manifest_path,
        near_root=sample.local_root,
        origin_base_url=origin_url,
        origin_budget_bytes=budget,
        origin_timeout_seconds=10.0,
    )
    app = create_app(settings=settings, manifest=sample.manifest)
    return ApiHandle(
        server=RunningServer(app, port), settings=settings, sample=sample, app=app
    )


@pytest_asyncio.fixture
async def api(sample: SampleData, origin_server: RunningServer):
    handle = make_api_server(sample, origin_server.base_url, free_port())
    await handle.server.start()
    try:
        yield handle
    finally:
        await handle.server.stop()


async def get_block(
    client: httpx.AsyncClient, restore_point: str, index: int, **kwargs
) -> httpx.Response:
    return await client.get(
        f"/restore-points/{restore_point}/blocks/{index}", **kwargs
    )
