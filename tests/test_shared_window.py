"""Requests share the origin fetch that overlaps their near-store check.

These tests pin the window semantics: interest is registered when a request
enters the endpoint, *before* the near check, and released when the near check
ends.  A same-block fetch that starts inside that window is shared even if it
settles before the near check finishes.  A request that only enters after such
a fetch settled is outside the window and follows the normal budget rules.
"""

from __future__ import annotations

import asyncio
import hashlib
import threading
from pathlib import Path

import pytest

from app.budget import EgressLedger
from app.errors import OriginTruncated, QuotaExhausted
from app.store import RestoreService
from common.manifest import BackupManifest, BlockSpec, parse_manifest
from tests.conftest import make_bytes

BLOCK = 4096
GOOD = make_bytes("rp:0", BLOCK)


def manifest_for() -> BackupManifest:
    return parse_manifest(
        {
            "restore_points": [
                {
                    "id": "rp",
                    "blocks": [
                        {
                            "index": 0,
                            "length": len(GOOD),
                            "sha256": hashlib.sha256(GOOD).hexdigest(),
                            "file": "000000.blk",
                        }
                    ],
                }
            ]
        }
    )


class GatedNearStore:
    """A near store whose reads return per-call results and can be held open.

    Call ``n`` (counting from 1) returns ``bodies.get(n, default)``.  Gated
    calls set ``entered[n]`` and block on ``release[n]`` inside the worker
    thread (``read_verified`` runs via ``asyncio.to_thread``), so the test can
    interleave other requests while it is still "checking".
    """

    def __init__(
        self, *, default: bytes | None = None, gated_calls: set[int] = frozenset(),
        bodies: dict[int, bytes | None] | None = None,
    ) -> None:
        self._default = default
        self._bodies = dict(bodies or {})
        self._gated_calls = set(gated_calls)
        self._lock = threading.Lock()
        self._calls = 0
        self.entered: dict[int, threading.Event] = {}
        self.release: dict[int, threading.Event] = {}
        for number in self._gated_calls:
            self.entered[number] = threading.Event()
            self.release[number] = threading.Event()

    async def wait_entered(self, number: int, timeout: float = 5.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        while not self.entered[number].is_set():
            if asyncio.get_running_loop().time() > deadline:
                raise AssertionError("near check did not start")
            await asyncio.sleep(0.01)

    def allow(self, number: int) -> None:
        self.release[number].set()

    def read_verified(self, restore_point: str, spec: BlockSpec) -> bytes | None:
        with self._lock:
            self._calls += 1
            number = self._calls
        if number in self._gated_calls:
            self.entered[number].set()
            assert self.release[number].wait(5.0), "near gate was never released"
        return self._bodies.get(number, self._default)


class ScriptedOrigin:
    """Origin double that counts fetches and, when held, waits for the test."""

    def __init__(
        self,
        *,
        fail_with: Exception | None = None,
        bytes_on_fail: int = 0,
        held: bool = False,
    ) -> None:
        self.fail_with = fail_with
        self.bytes_on_fail = bytes_on_fail
        self.held = held
        self.calls: list[tuple[str, int]] = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def fetch_block(self, restore_point, spec, *, on_bytes_read, chunk_size=None):
        self.calls.append((restore_point, spec.index))
        self.started.set()
        if self.held:
            await self.release.wait()
        if self.fail_with is not None:
            reported = min(self.bytes_on_fail, spec.length)
            if reported:
                on_bytes_read(reported)
            raise self.fail_with
        on_bytes_read(spec.length)
        return make_bytes(f"{restore_point}:{spec.index}", spec.length)


def make_service(near: GatedNearStore, origin: ScriptedOrigin, *, budget: int) -> RestoreService:
    return RestoreService(
        near_store=near,  # type: ignore[arg-type]
        ledger=EgressLedger(budget),
        origin=origin,  # type: ignore[arg-type]
    )


async def start_and_settle_fetch(service: RestoreService, origin: ScriptedOrigin) -> None:
    """Wait for the held fetch to start, release it, and wait for settlement."""
    await asyncio.wait_for(origin.started.wait(), timeout=5)
    origin.release.set()
    for _ in range(300):
        if service.ledger.snapshot().reserved_bytes == 0:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("fetch did not settle")  # pragma: no cover


async def test_slow_near_check_shares_already_settled_fetch():
    """The fetch settles while another request is still checking the near copy."""
    near = GatedNearStore(default=None, gated_calls={1})
    origin = ScriptedOrigin(held=True)
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    slow = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)

    # A second request finishes its near check first and runs the fetch.
    fast = asyncio.create_task(service.get_block("rp", spec))
    await start_and_settle_fetch(service, origin)
    assert (await fast).body == GOOD

    # Only now does the slower request finish its near check and look up the
    # shared fetch -- which has already settled successfully.
    near.allow(1)
    slow_payload = await slow

    assert slow_payload.source == "origin"
    assert slow_payload.body == GOOD
    assert origin.calls == [("rp", 0)]
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == BLOCK
    assert snapshot.reserved_bytes == 0


async def test_slow_near_check_shares_settled_failure():
    """A settled shared failure is reported to the request still checking near."""
    near = GatedNearStore(default=None, gated_calls={1})
    origin = ScriptedOrigin(held=True, fail_with=OriginTruncated("short"), bytes_on_fail=1000)
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    slow = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)

    fast = asyncio.create_task(service.get_block("rp", spec))
    await start_and_settle_fetch(service, origin)
    with pytest.raises(OriginTruncated):
        await fast

    near.allow(1)
    with pytest.raises(OriginTruncated):
        await slow

    # One fetch, and only the bytes actually read are charged once.
    assert origin.calls == [("rp", 0)]
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == 1000
    assert snapshot.reserved_bytes == 0


async def test_verified_near_block_wins_without_waiting_for_origin():
    """A near hit is delivered even while a same-block fetch is in progress."""
    # Call 1 (the slow request) sees a good near copy; call 2 sees it missing
    # and therefore runs the origin fetch that call 1 overlaps.
    near = GatedNearStore(default=None, gated_calls={1}, bodies={1: GOOD})
    origin = ScriptedOrigin(held=True)
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    slow = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)

    fast = asyncio.create_task(service.get_block("rp", spec))
    await asyncio.wait_for(origin.started.wait(), timeout=5)

    # The origin fetch is still held; the near hit must not wait for it.
    near.allow(1)
    slow_payload = await asyncio.wait_for(slow, timeout=5)
    assert slow_payload.source == "near"
    assert slow_payload.body == GOOD

    origin.release.set()
    assert (await fast).body == GOOD
    # Only the origin request spent budget; the near hit cost nothing.
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_request_entering_after_settle_starts_a_new_fetch():
    """Entering after a fetch settled is outside the window: normal rules apply."""
    near = GatedNearStore(default=None)
    origin = ScriptedOrigin()
    service = make_service(near, origin, budget=BLOCK * 2)
    spec = manifest_for().require_block("rp", 0)

    first = await service.get_block("rp", spec)
    assert first.source == "origin"
    assert origin.calls == [("rp", 0)]

    # The budget still covers one more block: a fresh fetch is started.
    origin.started.clear()
    origin.release.clear()
    second = asyncio.create_task(service.get_block("rp", spec))
    await start_and_settle_fetch(service, origin)
    assert (await second).source == "origin"
    assert origin.calls == [("rp", 0), ("rp", 0)]
    assert service.ledger.snapshot().used_bytes == BLOCK * 2


async def test_request_entering_after_settle_gets_507_without_budget():
    """Only one block of budget: an outside-the-window request cannot refetch."""
    near = GatedNearStore(default=None)
    origin = ScriptedOrigin()
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    await service.get_block("rp", spec)
    assert service.ledger.snapshot().used_bytes == BLOCK

    with pytest.raises(QuotaExhausted):
        await service.get_block("rp", spec)
    assert origin.calls == [("rp", 0)]


async def test_new_fetch_does_not_hijack_old_window():
    """A request already in its near check keeps the old fetch's outcome.

    An out-of-window request later starts a second fetch (which fails); the
    in-window request must still receive the first fetch's successful block,
    and no third fetch is made on its behalf.
    """
    near = GatedNearStore(default=None, gated_calls={1})
    origin = ScriptedOrigin(held=True)
    service = make_service(near, origin, budget=BLOCK * 2)
    spec = manifest_for().require_block("rp", 0)

    in_window = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)

    opener = asyncio.create_task(service.get_block("rp", spec))
    await start_and_settle_fetch(service, origin)
    assert (await opener).source == "origin"

    # Enter strictly after the first fetch settled while in_window is still
    # checking its near copy; this request is outside the window.
    origin.fail_with = OriginTruncated("short")
    origin.bytes_on_fail = 1000
    origin.started.clear()
    origin.release.clear()
    late = asyncio.create_task(service.get_block("rp", spec))
    await start_and_settle_fetch(service, origin)
    with pytest.raises(OriginTruncated):
        await late

    # The in-window request joins the *first* (successful) fetch, not the new
    # failing one, and does not trigger a fetch of its own.
    near.allow(1)
    in_window_payload = await in_window
    assert in_window_payload.body == GOOD
    assert origin.calls == [("rp", 0), ("rp", 0)]
    snapshot = service.ledger.snapshot()
    assert snapshot.used_bytes == BLOCK + 1000
    assert snapshot.reserved_bytes == 0


async def test_remaining_waiters_survive_initiator_disconnect():
    """A request parked before the fetch started does not lose its result."""
    near = GatedNearStore(default=None, gated_calls={1, 2})
    origin = ScriptedOrigin(held=True)
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    initiator = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)
    waiter = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(2)

    # Release the waiter's near check so it starts the fetch, then drop the
    # initiator while it is still checking the near copy.
    near.allow(2)
    await asyncio.wait_for(origin.started.wait(), timeout=5)
    initiator.cancel()
    with pytest.raises(asyncio.CancelledError):
        await initiator
    near.allow(1)  # let the orphaned near thread finish

    origin.release.set()
    payload = await waiter
    assert payload.body == GOOD
    assert origin.calls == [("rp", 0)]
    assert service.ledger.snapshot().used_bytes == BLOCK


async def test_cancelled_near_check_does_not_leave_a_stale_gate():
    """Cancelling during the near check must deregister the block interest."""
    near = GatedNearStore(default=None, gated_calls={1})
    origin = ScriptedOrigin()
    service = make_service(near, origin, budget=BLOCK)
    spec = manifest_for().require_block("rp", 0)

    task = asyncio.create_task(service.get_block("rp", spec))
    await near.wait_entered(1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    near.allow(1)  # let the orphaned near thread finish

    # A later request is not attached to a fetch nobody started on our behalf.
    recipient = await service.get_block("rp", spec)
    assert recipient.source == "origin"
    assert origin.calls == [("rp", 0)]
