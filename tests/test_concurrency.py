"""Concurrency semantics: one origin fetch per block, waiters survive a
disconnecting initiator, and failure is shared instead of retried per waiter."""

from __future__ import annotations

import asyncio
import contextlib

import httpx

from offsite.main import create_app as create_origin_app
from tests.conftest import (
    RunningServer,
    build_sample,
    free_port,
    make_api_server,
)


class CountingOrigin:
    """Wraps the origin ASGI app and counts per-block GET requests."""

    def __init__(self, app) -> None:
        self.app = app
        self.counts: dict[str, int] = {}
        self.started = asyncio.Event()
        self.release: asyncio.Event | None = None

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            path = scope["path"]
            if "/blocks/" in path:
                self.counts[path] = self.counts.get(path, 0) + 1
                self.started.set()
                if self.release is not None:
                    # Hold the upstream response open until the test says so.
                    await self.release.wait()
        await self.app(scope, receive, send)


@contextlib.asynccontextmanager
async def concurrency_stack(tmp_path, *, rate=0, delay=0.0, budget=4 * 1024 * 1024):
    sample = build_sample(
        tmp_path / "data",
        {
            "rp": {"blocks": 2, "size": 256 * 1024, "missing_local": {0, 1}},
        },
    )
    inner = create_origin_app(
        root=sample.origin_root,
        manifest=sample.manifest,
        rate_bytes_per_sec=rate,
        delay_seconds=delay,
    )
    counting = CountingOrigin(inner)
    origin = RunningServer(counting, free_port())
    await origin.start()
    api = make_api_server(sample, origin.base_url, free_port(), budget=budget)
    await api.server.start()
    try:
        yield sample, api, counting
    finally:
        await api.server.stop()
        await origin.stop()


async def test_concurrent_requests_share_one_origin_fetch(tmp_path):
    async with concurrency_stack(tmp_path) as (sample, api, counting):
        async with api.client() as client:
            responses = await asyncio.gather(
                *[client.get("/restore-points/rp/blocks/0") for _ in range(8)]
            )
        assert [r.status_code for r in responses] == [200] * 8
        assert all(r.content == sample.blocks[("rp", 0)] for r in responses)
        assert counting.counts["/restore-points/rp/blocks/0"] == 1
        # One fetch, one charge.
        assert api.ledger.snapshot().used_bytes == 256 * 1024


async def test_waiter_survives_initiator_disconnect(tmp_path):
    """The first client hangs up mid-fetch; the others still get the block."""
    async with concurrency_stack(tmp_path, rate=64 * 1024) as (sample, api, counting):
        first = httpx.AsyncClient(base_url=api.base_url, timeout=30.0)
        others = [httpx.AsyncClient(base_url=api.base_url, timeout=30.0) for _ in range(3)]
        try:
            tasks = [
                asyncio.create_task(
                    client.get("/restore-points/rp/blocks/0")
                )
                for client in others
            ]
            # Start the fetch through a raw socket so we can drop it hard.
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", api.port
            )
            writer.write(
                f"GET /restore-points/rp/blocks/0 HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{api.port}\r\n\r\n".encode()
            )
            await writer.drain()

            # Ensure the origin fetch has begun, then break the first client.
            await asyncio.wait_for(counting.started.wait(), timeout=5)
            await asyncio.sleep(0.15)
            writer.transport.abort()
            with contextlib.suppress(Exception):
                await reader.read()

            responses = await asyncio.gather(*tasks)
            assert [r.status_code for r in responses] == [200] * 3
            assert all(r.content == sample.blocks[("rp", 0)] for r in responses)
            assert counting.counts["/restore-points/rp/blocks/0"] == 1
        finally:
            await first.aclose()
            for client in others:
                await client.aclose()


async def test_disconnect_does_not_cancel_inflight_fetch(tmp_path):
    async with concurrency_stack(tmp_path, rate=64 * 1024) as (sample, api, counting):
        async with api.client() as client:
            reader, writer = await asyncio.open_connection("127.0.0.1", api.port)
            writer.write(
                f"GET /restore-points/rp/blocks/0 HTTP/1.1\r\n"
                f"Host: 127.0.0.1:{api.port}\r\n\r\n".encode()
            )
            await writer.drain()
            await asyncio.wait_for(counting.started.wait(), timeout=5)
            writer.transport.abort()
            with contextlib.suppress(Exception):
                await reader.read()

            # A late waiter joins the still-running fetch.
            await asyncio.sleep(0.2)
            late = await client.get("/restore-points/rp/blocks/0")
            assert late.status_code == 200
            assert late.content == sample.blocks[("rp", 0)]
        assert counting.counts["/restore-points/rp/blocks/0"] == 1
        # The full block was read from the origin, so it is fully charged.
        assert api.ledger.snapshot().used_bytes == 256 * 1024
        assert api.ledger.snapshot().reserved_bytes == 0


async def test_shared_failure_is_reported_to_every_waiter(tmp_path):
    async with concurrency_stack(tmp_path) as (sample, api, counting):
        # Point the API at a block path the origin does not have by deleting
        # the origin file first.
        (sample.origin_path("rp", 1)).unlink()
        async with api.client() as client:
            responses = await asyncio.gather(
                *[client.get("/restore-points/rp/blocks/1") for _ in range(5)]
            )
        assert [r.status_code for r in responses] == [502] * 5
        assert all(
            r.json()["error"]["code"] == "origin_unavailable" for r in responses
        )
        assert counting.counts["/restore-points/rp/blocks/1"] == 1
        # Nothing was read, so the whole reservation was refunded.
        assert api.ledger.snapshot().used_bytes == 0
        assert api.ledger.snapshot().reserved_bytes == 0


async def test_waiters_after_completion_start_a_new_fetch(tmp_path):
    async with concurrency_stack(tmp_path) as (sample, api, counting):
        async with api.client() as client:
            first = await client.get("/restore-points/rp/blocks/0")
            second = await client.get("/restore-points/rp/blocks/0")
        assert first.status_code == second.status_code == 200
        assert counting.counts["/restore-points/rp/blocks/0"] == 2


async def test_overlapping_slow_near_check_shares_settled_success(tmp_path):
    """Budget for exactly one block: a request still checking a missing near
    block after another request already fetched and settled must share that
    result, not start a second fetch and fail with 507."""
    import threading
    import time

    async with concurrency_stack(
        tmp_path, budget=256 * 1024
    ) as (sample, api, counting):
        service = api.runtime.service
        real_read = service.near_store.read_verified
        lock = threading.Lock()
        call_count = 0

        def delayed_first_call(restore_point, spec):
            nonlocal call_count
            with lock:
                call_count += 1
                mine = call_count
            if mine == 1:
                # Hold this request's near check past the other's whole fetch.
                time.sleep(0.5)
            return real_read(restore_point, spec)

        service.near_store.read_verified = delayed_first_call  # type: ignore[method-assign]

        async with api.client() as client:
            slow = asyncio.create_task(client.get("/restore-points/rp/blocks/0"))
            await asyncio.sleep(0.1)  # ensure the slow one entered first
            fast = await client.get("/restore-points/rp/blocks/0")
            slow_response = await slow

        assert fast.status_code == 200
        assert fast.content == sample.blocks[("rp", 0)]
        assert slow_response.status_code == 200
        assert slow_response.content == sample.blocks[("rp", 0)]
        assert slow_response.headers["x-block-source"] == "origin"
        # One origin fetch, one block charged; the slow request did not 507.
        assert counting.counts["/restore-points/rp/blocks/0"] == 1
        assert api.ledger.snapshot().used_bytes == 256 * 1024
        assert api.ledger.snapshot().reserved_bytes == 0
