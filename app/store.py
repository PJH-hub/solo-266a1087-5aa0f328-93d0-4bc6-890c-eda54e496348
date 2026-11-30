"""Near-store reads, verified origin fetches, and per-block single flight.

Semantics implemented here:

* A near block is used only when its size matches the manifest and its SHA-256
  matches.  Anything else (missing, unreadable, wrong length, wrong digest)
  counts as "not available locally" and falls through to the origin.
* The origin is consulted only after the egress ledger reserved the *whole*
  block.  If the balance cannot cover one full block the fetch is rejected
  before any bytes leave the box; near-store reads are unaffected.
* Requests that overlap in time share origin fetches.  A request records the
  fetch state for its block as it enters the endpoint, *before* reading the
  near store.  If its near block turns out to be missing or invalid, it joins
  the first origin fetch it encountered between entering and finishing its
  near check -- even when that fetch has already settled -- and receives the
  same block or the same error.  The origin bytes are paid for once per fetch,
  which is why these waiters do not need their own reservation.  A request
  that enters *after* that fetch settled is not part of the window and starts
  or joins a new fetch under the normal budget rules.  The fetch is not tied
  to the request that started it, so a disconnecting client cannot cancel it
  and the remaining waiters still get the result.
* A short origin body is rejected, the bytes that did arrive are charged, and
  the rest of the reservation is refunded.
* A complete body with the wrong digest is rejected, every byte read is
  charged, and nothing is handed to the client.
* Origin blocks are never written back into the near store.  The near store is
  restore media supplied out of band; the API only reads it.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import httpx

from common.manifest import BlockSpec, is_safe_component
from common.paths import resolve_within

from .budget import EgressLedger
from .errors import (
    OriginChecksumMismatch,
    OriginLengthMismatch,
    OriginTimeout,
    OriginTruncated,
    OriginUnavailable,
    QuotaExhausted,
)

logger = logging.getLogger(__name__)

ORIGIN_CHUNK_SIZE = 64 * 1024


@dataclass(frozen=True, slots=True)
class BlockPayload:
    body: bytes
    source: str  # "near" | "origin"


class NearStore:
    """Read-only access to blocks that are already on the local restore media."""

    def __init__(self, root: Path) -> None:
        self._root = root

    @property
    def root(self) -> Path:
        return self._root

    def path_for(self, restore_point: str, spec: BlockSpec) -> Path:
        if not is_safe_component(restore_point):
            raise ValueError("unsafe restore point")
        return resolve_within(self._root, f"{restore_point}/{spec.filename}")

    def read_verified(self, restore_point: str, spec: BlockSpec) -> bytes | None:
        """Return the block body iff it is present, correctly sized and hashed."""
        try:
            path = self.path_for(restore_point, spec)
        except ValueError as exc:
            logger.warning("near path for %s rejected: %s", restore_point, exc)
            return None
        try:
            size = path.stat().st_size
        except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
            return None
        except OSError as exc:
            logger.warning("near block %s is unreadable: %s", path, exc)
            return None
        if size != spec.length:
            # Check before reading so an oversized rogue file is never loaded
            # into memory just to be rejected.
            logger.warning(
                "near block %s has %d bytes, manifest says %d; trying origin",
                path,
                size,
                spec.length,
            )
            return None
        try:
            data = path.read_bytes()
        except OSError as exc:
            logger.warning("near block %s is unreadable: %s", path, exc)
            return None
        if len(data) != spec.length:  # changed between stat and read
            return None
        if hashlib.sha256(data).hexdigest() != spec.sha256:
            logger.warning(
                "near block %s failed sha256 verification; trying origin", path
            )
            return None
        return data


@dataclass
class FetchGate:
    """A request's registration in a block's single-flight window.

    A request holds a gate from the moment it enters ``get_block`` until its
    near-store check finishes.  If a fetch is already running at entry the gate
    points at it; otherwise the gate is parked and the *first* fetch created
    for that block afterwards is attached to it.  The gate keeps the task
    reference, so a fetch that settles while the near check is still running
    can still be awaited for its exact outcome.
    """

    task: asyncio.Task[BlockPayload] | None = None


class SingleFlight:
    """Runs at most one origin fetch per key, shared by concurrent callers.

    Deduplication is scoped to a request's near-check window rather than only
    to the instant a fetch happens to be running.  ``enter`` is called as the
    request enters the endpoint; ``leave`` when its near check ends.  A gate
    that is parked when no fetch is running is attached to the first fetch
    created for the block, even if that fetch finishes before the request's
    near check does.  A request that enters after the fetch settled does not
    see it: the finished entry is removed and its gate is parked, so it starts
    a fresh fetch under the normal budget rules.  Consequently the origin is
    contacted and settled once per overlapping window, not once per waiter.

    Tasks are owned by this table, not by any request task, therefore caller
    cancellation does not cancel the fetch and the remaining waiters still get
    the result.  Exceptions are consumed by the done-callback so an abandoned
    fetch does not produce "exception was never retrieved" noise.
    """

    def __init__(self) -> None:
        self._entries: dict[tuple[str, int], asyncio.Task[BlockPayload]] = {}
        self._pending: dict[tuple[str, int], list[FetchGate]] = {}

    def __len__(self) -> int:
        return sum(1 for task in self._entries.values() if not task.done())

    def enter(self, key: tuple[str, int]) -> FetchGate:
        """Register interest in the fetch for ``key`` at request entry."""
        gate = FetchGate()
        task = self._entries.get(key)
        if task is not None and not task.done():
            # A fetch was already under way when we entered: that is the one
            # we share, even if it settles during our near check.
            gate.task = task
        else:
            # No live fetch yet; take the first one started while we verify.
            self._pending.setdefault(key, []).append(gate)
        return gate

    def leave(self, key: tuple[str, int], gate: FetchGate) -> None:
        """Deregister a gate whose request is done waiting (e.g. near hit)."""
        waiting = self._pending.get(key)
        if waiting is None:
            return
        try:
            waiting.remove(gate)
        except ValueError:
            pass
        else:
            if not waiting:
                del self._pending[key]

    def acquire(
        self,
        key: tuple[str, int],
        coro_factory: Callable[
            [], "asyncio.Future[BlockPayload] | asyncio.coroutines.Coroutine"
        ],
    ) -> asyncio.Task[BlockPayload]:
        """Return a live fetch for ``key``, starting one only if necessary.

        A running fetch is joined (normal budget rules already paid for it);
        otherwise a new one is created.  Every parked gate for the key is
        attached to the fetch that is created, so it is the first such request
        that gets to share the outcome.
        """
        task = self._entries.get(key)
        if task is not None and not task.done():
            return task

        task = asyncio.ensure_future(coro_factory())
        task.set_name(f"origin-fetch:{key[0]}:{key[1]}")
        self._entries[key] = task

        for gate in self._pending.pop(key, []):
            gate.task = task

        def _finished(finished: asyncio.Task[BlockPayload]) -> None:
            # Drop the entry as soon as it settles: requests that entered
            # before this point already hold the task through their gate,
            # while later arrivals must start a new fetch.
            if self._entries.get(key) is finished:
                del self._entries[key]
            if not finished.cancelled():
                # Consume the result; waiters get it independently.
                finished.exception()

        task.add_done_callback(_finished)
        return task


class OriginClient:
    """Streams one block from the offsite source over HTTP."""

    def __init__(
        self,
        base_url: str,
        *,
        timeout_seconds: float = 30.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport

    def block_url(self, restore_point: str, spec: BlockSpec) -> str:
        return f"{self._base_url}/restore-points/{restore_point}/blocks/{spec.index}"

    async def fetch_block(
        self,
        restore_point: str,
        spec: BlockSpec,
        *,
        on_bytes_read: Callable[[int], None],
        chunk_size: int = ORIGIN_CHUNK_SIZE,
    ) -> bytes:
        """Fetch and verify one block, reporting bytes as they arrive.

        ``on_bytes_read`` is called synchronously for every chunk received so
        the caller can charge partial transfers even when the fetch fails.
        At most ``spec.length`` bytes are accepted.  A short body raises
        ``OriginTruncated``; a full body with a bad digest raises
        ``OriginChecksumMismatch``.
        """
        url = self.block_url(restore_point, spec)
        buf = bytearray()
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self._timeout),
                transport=self._transport,
                follow_redirects=False,
            ) as client:
                async with client.stream("GET", url) as response:
                    if response.status_code != 200:
                        raise OriginUnavailable(
                            f"origin returned HTTP {response.status_code} for "
                            f"{restore_point} block {spec.index}"
                        )
                    declared = response.headers.get("content-length")
                    if declared is not None:
                        try:
                            declared_length = int(declared)
                        except ValueError:
                            declared_length = None
                        if declared_length is not None and declared_length > spec.length:
                            raise OriginLengthMismatch(
                                f"origin announced {declared_length} bytes for "
                                f"{restore_point} block {spec.index}, manifest says "
                                f"{spec.length}"
                            )

                    overflow = False
                    async for chunk in response.aiter_bytes(chunk_size):
                        if not chunk:
                            continue
                        remaining = spec.length - len(buf)
                        if remaining > 0:
                            take = chunk[:remaining]
                            buf.extend(take)
                            on_bytes_read(len(take))
                            chunk = chunk[remaining:]
                        if chunk:
                            # Anything past the manifest length means this is
                            # not the block we asked for.  Stop reading and
                            # reject; only bytes we took are charged.
                            overflow = True
                            break
                    if overflow:
                        raise OriginLengthMismatch(
                            f"origin sent more than {spec.length} bytes for "
                            f"{restore_point} block {spec.index}"
                        )
        except (OriginUnavailable, OriginLengthMismatch):
            raise
        except httpx.TimeoutException as exc:
            raise OriginTimeout(
                f"origin timed out fetching {restore_point} block {spec.index}"
            ) from exc
        except httpx.HTTPError as exc:
            if len(buf) < spec.length:
                # Some HTTP stacks surface a prematurely closed stream as a
                # protocol error rather than a clean EOF.
                raise OriginTruncated(
                    f"origin stream for {restore_point} block {spec.index} ended "
                    f"after {len(buf)} of {spec.length} bytes"
                ) from exc
            raise OriginUnavailable(
                f"origin request failed for {restore_point} block {spec.index}: {exc}"
            ) from exc

        if len(buf) != spec.length:
            raise OriginTruncated(
                f"origin sent {len(buf)} of {spec.length} bytes for "
                f"{restore_point} block {spec.index}"
            )

        digest = hashlib.sha256(buf).hexdigest()
        if digest != spec.sha256:
            raise OriginChecksumMismatch(
                f"origin block {restore_point}/{spec.index} failed sha256: "
                f"expected {spec.sha256}, got {digest}"
            )
        return bytes(buf)


class RestoreService:
    """Combines near reads, budget accounting and de-duplicated origin fetches."""

    def __init__(
        self,
        *,
        near_store: NearStore,
        ledger: EgressLedger,
        origin: OriginClient,
    ) -> None:
        self.near_store = near_store
        self.ledger = ledger
        self.origin = origin
        self._single_flight = SingleFlight()

    @property
    def in_flight_fetches(self) -> int:
        return len(self._single_flight)

    async def get_block(self, restore_point: str, spec: BlockSpec) -> BlockPayload:
        # Register interest in this block's origin fetch *before* reading the
        # near store.  A same-block fetch that starts while the near copy is
        # being verified is thereby "encountered": if the near copy turns out
        # to be missing or invalid we share that fetch's outcome, including
        # one that has already settled.  A request arriving only after the
        # fetch settled finds no entry and starts a new fetch under the normal
        # budget rules.
        key = (restore_point, spec.index)
        gate = self._single_flight.enter(key)
        try:
            near_body = await asyncio.to_thread(
                self.near_store.read_verified, restore_point, spec
            )
        except BaseException:
            self._single_flight.leave(key, gate)
            raise
        if near_body is not None:
            # Verified near block wins and needs no fetch; other requests
            # must not keep parking gates on our behalf.
            self._single_flight.leave(key, gate)
            return BlockPayload(body=near_body, source="near")
        return BlockPayload(
            body=await self._fetch_shared(restore_point, spec, gate), source="origin"
        )

    async def _fetch_shared(
        self, restore_point: str, spec: BlockSpec, gate: FetchGate
    ) -> bytes:
        task = gate.task
        if task is None:
            # Either we were the first to need a fetch, or no fetch existed
            # while we verified the near copy.  Start one (or join a live one)
            # under the normal budget rules; every gate parked for this block
            # is attached to it.
            task = self._single_flight.acquire(
                (restore_point, spec.index),
                coro_factory=lambda: self._origin_fetch(restore_point, spec),
            )
        # The shared task owns the origin connection.  Shielding it means a
        # cancelled waiter (client disconnected) only abandons its own await;
        # the fetch keeps running and every other waiter still gets the block.
        return await asyncio.shield(task)

    async def _origin_fetch(self, restore_point: str, spec: BlockSpec) -> bytes:
        ticket = self.ledger.reserve(spec.length)
        if ticket is None:
            raise QuotaExhausted(
                "egress budget cannot cover one full block; refusing origin fetch",
                extra={
                    "block_bytes": spec.length,
                    **self.ledger.snapshot().to_dict(),
                },
            )

        read_total = 0

        def on_bytes_read(count: int) -> None:
            nonlocal read_total
            read_total += count

        try:
            body = await self.origin.fetch_block(
                restore_point, spec, on_bytes_read=on_bytes_read
            )
        except asyncio.CancelledError:
            # Account before propagating so cancellation cannot leak quota.
            self.ledger.settle(
                ticket, spec.length, charged_bytes=min(read_total, spec.length)
            )
            raise
        except BaseException:
            # Broken stream, bad digest, timeout, HTTP error: charge the bytes
            # that actually arrived, return the unused part of the reservation.
            self.ledger.settle(
                ticket, spec.length, charged_bytes=min(read_total, spec.length)
            )
            raise
        else:
            # A complete block was read; it is charged in full even if the
            # client later disconnects before delivery.
            self.ledger.settle(ticket, spec.length, charged_bytes=spec.length)
            return body
