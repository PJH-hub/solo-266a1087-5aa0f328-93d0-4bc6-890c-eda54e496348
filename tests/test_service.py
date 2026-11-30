"""Service-level tests using a programmable fake origin (no HTTP)."""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path

import pytest

from app.budget import EgressLedger
from app.errors import (
    OriginChecksumMismatch,
    OriginTruncated,
    QuotaExhausted,
)
from app.store import NearStore, RestoreService
from common.manifest import parse_manifest
from tests.conftest import make_bytes

BLOCK = 4096


def manifest_for(blocks: int = 2):
    specs = []
    for index in range(blocks):
        data = make_bytes(f"rp:{index}", BLOCK)
        specs.append(
            {
                "index": index,
                "length": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "file": f"{index:06d}.blk",
            }
        )
    return parse_manifest({"restore_points": [{"id": "rp", "blocks": specs}]})


class FakeOrigin:
    def __init__(self, manifest, *, delay: float = 0.0) -> None:
        self.manifest = manifest
        self.delay = delay
        self.calls: list[tuple[str, int]] = []
        self.fail_with: Exception | None = None
        self.bytes_before_failure = 0

    async def fetch_block(self, restore_point, spec, *, on_bytes_read, chunk_size=None):
        self.calls.append((restore_point, spec.index))
        if self.delay:
            await asyncio.sleep(self.delay)
        data = make_bytes(f"{restore_point}:{spec.index}", spec.length)
        if self.fail_with is not None:
            reported = min(self.bytes_before_failure, len(data))
            if reported:
                on_bytes_read(reported)
            raise self.fail_with
        on_bytes_read(len(data))
        if hashlib.sha256(data).hexdigest() != spec.sha256:
            raise OriginChecksumMismatch("bad digest")
        return data


def build_service(tmp_path: Path, *, budget: int = 1_000_000, delay: float = 0.0):
    manifest = manifest_for()
    origin = FakeOrigin(manifest, delay=delay)
    service = RestoreService(
        near_store=NearStore(tmp_path / "local"),
        ledger=EgressLedger(budget),
        origin=origin,  # type: ignore[arg-type]
    )
    return manifest, origin, service


async def test_cancelled_waiter_does_not_cancel_shared_fetch(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.2)
    spec = manifest.require_block("rp", 0)

    initiator = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.05)  # let the fetch start
    assert service.in_flight_fetches == 1
    waiter = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.02)

    initiator.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initiator

    payload = await waiter
    assert payload.body == make_bytes("rp:0", BLOCK)
    assert payload.source == "origin"
    assert origin.calls == [("rp", 0)]
    assert service.in_flight_fetches == 0
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_waiter_can_join_after_initiator_gone(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.15)
    spec = manifest.require_block("rp", 1)

    initiator = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.sleep(0.05)
    initiator.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initiator
    # The fetch is still running; a new caller joins it.
    assert service.in_flight_fetches == 1
    payload = await service.get_block("rp", spec)
    assert payload.body == make_bytes("rp:1", BLOCK)
    assert origin.calls == [("rp", 1)]


async def test_quota_refusal_happens_before_origin_contact(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK - 1)
    spec = manifest.require_block("rp", 0)
    with pytest.raises(QuotaExhausted):
        await service.get_block("rp", spec)
    assert origin.calls == []
    assert service.ledger.snapshot().reserved_bytes == 0
    assert service.ledger.snapshot().used_bytes == 0


async def test_checksum_failure_charges_read_bytes_and_returns_rest(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK * 2)
    origin.fail_with = OriginChecksumMismatch("bad digest")
    origin.bytes_before_failure = BLOCK
    spec = manifest.require_block("rp", 0)
    with pytest.raises(OriginChecksumMismatch):
        await service.get_block("rp", spec)
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == BLOCK
    assert snapshot.reserved_bytes == 0


async def test_truncation_charges_only_delivered_bytes(tmp_path):
    manifest, origin, service = build_service(tmp_path, budget=BLOCK)
    origin.fail_with = OriginTruncated("short")
    origin.bytes_before_failure = 1000
    spec = manifest.require_block("rp", 1)
    with pytest.raises(OriginTruncated):
        await service.get_block("rp", spec)
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == 1000
    assert snapshot.remaining_bytes == BLOCK - 1000


async def test_near_store_wins_and_costs_nothing(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(make_bytes("rp:0", BLOCK))
    payload = await service.get_block("rp", spec)
    assert payload.source == "near"
    assert origin.calls == []
    assert service.ledger.snapshot().used_bytes == 0


async def test_corrupt_near_block_falls_through_to_origin(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(b"\x00" * BLOCK)
    payload = await service.get_block("rp", spec)
    assert payload.source == "origin"
    assert origin.calls == [("rp", 0)]


async def test_wrong_length_near_block_falls_through_to_origin(tmp_path):
    manifest, origin, service = build_service(tmp_path)
    spec = manifest.require_block("rp", 0)
    target = tmp_path / "local" / "rp" / spec.filename
    target.parent.mkdir(parents=True)
    target.write_bytes(b"\x00" * (BLOCK - 1))
    payload = await service.get_block("rp", spec)
    assert payload.source == "origin"


async def test_single_flight_keyed_by_restore_point_and_index(tmp_path):
    manifest, origin, service = build_service(tmp_path, delay=0.05)
    spec0 = manifest.require_block("rp", 0)
    spec1 = manifest.require_block("rp", 1)
    await asyncio.gather(
        service.get_block("rp", spec0),
        service.get_block("rp", spec1),
        service.get_block("rp", spec0),
    )
    assert sorted(origin.calls) == [("rp", 0), ("rp", 1)]
    assert service.ledger.snapshot().used_bytes == BLOCK * 2
