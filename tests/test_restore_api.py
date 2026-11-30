"""End-to-end tests against a real origin server and the restore API."""

from __future__ import annotations

import hashlib

from tests.conftest import build_sample, free_port, make_api_server


def digest(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


async def test_near_block_served_without_origin(sample, api):
    async with api.client() as client:
        response = await client.get("/restore-points/rp-main/blocks/0")
        assert response.status_code == 200
        assert response.content == sample.blocks[("rp-main", 0)]
        assert response.headers["x-block-source"] == "near"
        assert response.headers["x-block-sha256"] == digest(response.content)


async def test_missing_near_block_falls_back_to_origin(sample, api):
    async with api.client() as client:
        response = await client.get("/restore-points/rp-main/blocks/1")
        assert response.status_code == 200
        assert response.content == sample.blocks[("rp-main", 1)]
        assert response.headers["x-block-source"] == "origin"
        assert int(api.ledger.snapshot().used_bytes) == len(
            sample.blocks[("rp-main", 1)]
        )


async def test_local_never_backfilled(sample, api):
    """Origin blocks are delivered but not written into the near store."""
    missing = sample.local_path("rp-main", 1)
    assert not missing.exists()
    async with api.client() as client:
        first = await client.get("/restore-points/rp-main/blocks/1")
        second = await client.get("/restore-points/rp-main/blocks/1")
    assert first.status_code == second.status_code == 200
    # No lazy cache, so the second request is another origin fetch.
    assert second.headers["x-block-source"] == "origin"
    assert not missing.exists()


async def test_near_block_with_bad_length_is_refetched(tmp_path):
    sample = build_sample(
        tmp_path / "data",
        {"rp": {"blocks": 1, "missing_local": set(), "size": 2048}},
    )
    path = sample.local_path("rp", 0)
    path.write_bytes(path.read_bytes()[:1024])

    from tests.conftest import RunningServer

    origin_app = __import__("offsite.main", fromlist=["create_app"]).create_app(
        root=sample.origin_root, manifest=sample.manifest
    )
    origin = RunningServer(origin_app, free_port())
    await origin.start()
    api = make_api_server(sample, origin.base_url, free_port())
    await api.server.start()
    try:
        async with api.client() as client:
            response = await client.get("/restore-points/rp/blocks/0")
        assert response.status_code == 200
        assert response.headers["x-block-source"] == "origin"
        assert response.content == sample.blocks[("rp", 0)]
        assert api.ledger.snapshot().used_bytes == 2048
    finally:
        await api.server.stop()
        await origin.stop()


async def test_near_block_with_bad_digest_is_refetched(sample, api):
    # Block 3 exists locally with a correct digest; corrupt it in place.
    path = sample.local_path("rp-main", 3)
    body = bytearray(path.read_bytes())
    body[10] ^= 0xFF
    path.write_bytes(bytes(body))
    try:
        async with api.client() as client:
            response = await client.get("/restore-points/rp-main/blocks/3")
        assert response.status_code == 200
        assert response.headers["x-block-source"] == "origin"
        assert response.content == sample.blocks[("rp-main", 3)]
    finally:
        path.write_bytes(sample.blocks[("rp-main", 3)])


async def test_all_local_request_does_not_touch_budget(api):
    async with api.client() as client:
        for index in range(2):
            response = await client.get(f"/restore-points/rp-all-local/blocks/{index}")
            assert response.status_code == 200
            assert response.headers["x-block-source"] == "near"
    assert api.ledger.snapshot().used_bytes == 0


async def test_unknown_restore_point_and_block(sample, api):
    async with api.client() as client:
        missing_point = await client.get("/restore-points/nope/blocks/0")
        missing_block = await client.get("/restore-points/rp-main/blocks/99")
        bad_index = await client.get("/restore-points/rp-main/blocks/not-a-number")
    assert missing_point.status_code == 404
    assert missing_point.json()["error"]["code"] == "restore_point_not_found"
    assert missing_block.status_code == 404
    assert missing_block.json()["error"]["code"] == "block_not_found"
    assert bad_index.status_code == 422


async def test_restore_point_listing(sample, api):
    async with api.client() as client:
        listing = await client.get("/restore-points")
        detail = await client.get("/restore-points/rp-main")
    assert listing.status_code == 200
    ids = {point["id"] for point in listing.json()["restore_points"]}
    assert ids == {"rp-main", "rp-all-local"}
    assert [b["index"] for b in detail.json()["blocks"]] == [0, 1, 2, 3]


async def test_health_and_budget_endpoints(api):
    async with api.client() as client:
        health = await client.get("/healthz")
        budget = await client.get("/budget")
    assert health.status_code == 200
    payload = budget.json()
    assert payload["limit_bytes"] == api.settings.origin_budget_bytes
    assert payload["used_bytes"] == 0
