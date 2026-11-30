"""Egress budget behaviour observed through the HTTP API."""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest

from offsite.main import create_app as create_origin_app
from tests.conftest import (
    RunningServer,
    build_sample,
    free_port,
    make_api_server,
)


@asynccontextmanager
async def start_stack(sample, *, budget=4096):
    origin_app = create_origin_app(
        root=sample.origin_root, manifest=sample.manifest, allow_faults=True
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    api = make_api_server(sample, origin.base_url, free_port(), budget=budget)
    await api.server.start()
    try:
        yield api, origin
    finally:
        await api.server.stop()
        await origin.stop()


@pytest.fixture
async def stacked(tmp_path):
    """Origin + API sharing a fixed, small budget (4 KiB)."""
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 4, "size": 1024, "missing_local": {0, 1, 2, 3}}},
    )
    async with start_stack(sample) as pair:
        yield (sample, *pair)


async def test_budget_covers_exactly_four_blocks(stacked):
    sample, api, _ = stacked
    async with api.client() as client:
        for index in range(4):
            response = await client.get(f"/restore-points/rp/blocks/{index}")
            assert response.status_code == 200
            assert response.content == sample.blocks[("rp", index)]
        exhausted = await client.get("/restore-points/rp/blocks/0")
    assert exhausted.status_code == 507
    assert exhausted.json()["error"]["code"] == "origin_budget_exhausted"
    snapshot = api.ledger.snapshot()
    assert snapshot.used_bytes == 4096
    assert snapshot.remaining_bytes == 0


async def test_partial_block_balance_refuses_new_origin_fetch(stacked):
    sample, api, _ = stacked
    # Spend 3.5 KiB, leaving 512 B: enough for a read, not for a whole block.
    ticket = api.ledger.reserve(4096)
    api.ledger.settle(ticket, 4096, charged_bytes=3584)
    assert api.ledger.remaining_bytes == 512

    async with api.client() as client:
        response = await client.get("/restore-points/rp/blocks/0")
    assert response.status_code == 507
    body = response.json()["error"]
    assert body["code"] == "origin_budget_exhausted"
    assert body["block_bytes"] == 1024
    assert body["remaining_bytes"] == 512
    # Refusal costs nothing: no bytes were read.
    assert api.ledger.snapshot().used_bytes == 3584


async def test_near_reads_still_served_when_budget_exhausted(stacked):
    sample, api, _ = stacked
    local = sample.local_path("rp", 0)
    local.parent.mkdir(parents=True, exist_ok=True)
    local.write_bytes(sample.blocks[("rp", 0)])

    ticket = api.ledger.reserve(4096)  # hold the entire quota
    async with api.client() as client:
        near = await client.get("/restore-points/rp/blocks/0")
        origin = await client.get("/restore-points/rp/blocks/1")
    assert near.status_code == 200
    assert near.headers["x-block-source"] == "near"
    assert origin.status_code == 507
    api.ledger.refund(ticket, 4096)


async def test_budget_endpoint_reflects_origin_spend(stacked):
    sample, api, _ = stacked
    async with api.client() as client:
        before = (await client.get("/budget")).json()
        await client.get("/restore-points/rp/blocks/0")
        after = (await client.get("/budget")).json()
    assert before["used_bytes"] == 0
    assert after["used_bytes"] == 1024
    assert after["remaining_bytes"] == 3072


async def test_budget_is_shared_across_restore_points(tmp_path):
    sample = build_sample(
        tmp_path / "shared",
        {
            "rp-a": {"blocks": 2, "size": 1024, "missing_local": {0, 1}},
            "rp-b": {"blocks": 2, "size": 1024, "missing_local": {0, 1}},
        },
    )
    async with start_stack(sample) as (api, _origin):
        async with api.client() as client:
            first = await client.get("/restore-points/rp-a/blocks/0")
            second = await client.get("/restore-points/rp-b/blocks/0")
            third = await client.get("/restore-points/rp-a/blocks/1")
            fourth = await client.get("/restore-points/rp-b/blocks/1")
            fifth = await client.get("/restore-points/rp-a/blocks/0")
        assert [r.status_code for r in (first, second, third, fourth)] == [200] * 4
        assert fifth.status_code == 507
        assert api.ledger.snapshot().used_bytes == 4096


async def test_origin_failure_refunds_but_charges_partial_bytes(tmp_path):
    sample = build_sample(
        tmp_path / "fault",
        {"rp": {"blocks": 1, "size": 4096, "missing_local": {0}}},
    )
    # Env-level fault injection: applies to every origin block request, so the
    # restore API (which never forwards fault parameters) is exercised too.
    origin_app = create_origin_app(
        root=sample.origin_root,
        manifest=sample.manifest,
        default_fault="truncate:1000",
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    api = make_api_server(sample, origin.base_url, free_port(), budget=4096)
    await api.server.start()
    try:
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "origin_truncated"
        snapshot = api.ledger.snapshot()
        assert snapshot.reserved_bytes == 0
        assert snapshot.used_bytes == 1000
        assert snapshot.remaining_bytes == 4096 - 1000
    finally:
        await api.server.stop()
        await origin.stop()


async def test_origin_checksum_failure_charges_full_block_and_refuses(tmp_path):
    sample = build_sample(
        tmp_path / "corrupt",
        {"rp": {"blocks": 1, "size": 1024, "missing_local": {0}}},
    )
    # Env-level fault injection makes the origin corrupt every block it sends.
    origin_app = create_origin_app(
        root=sample.origin_root,
        manifest=sample.manifest,
        default_fault="corrupt",
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    api = make_api_server(sample, origin.base_url, free_port(), budget=2048)
    await api.server.start()
    try:
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
            assert response.status_code == 502
            assert response.json()["error"]["code"] == "origin_checksum_mismatch"
            # A complete (but corrupt) block was read: all 1024 bytes are charged.
            snapshot = api.ledger.snapshot()
            assert snapshot.used_bytes == 1024
            assert snapshot.reserved_bytes == 0
            # Still one full block of headroom for the retry...
            retry = await client.get("/restore-points/rp/blocks/0")
        assert retry.status_code == 502
        # ...but a third attempt can no longer pay for a whole block.
        async with api.client() as client:
            refused = await client.get("/restore-points/rp/blocks/0")
        assert refused.status_code == 507
    finally:
        await api.server.stop()
        await origin.stop()
