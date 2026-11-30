"""Egress budget ledger shared by every restore request.

The budget is measured in bytes.  A block may only be fetched from the offsite
origin when the *whole* block fits in the remaining balance.  Bytes that were
reserved for a fetch and then not delivered (validation failure, short read,
failed request, client disconnect) are returned to the ledger; bytes that were
actually read from the origin are charged even if the client never receives
them.

Ledger methods are deliberately synchronous.  The restore API is asyncio and
single-threaded, so a coroutine cannot be pre-empted between two plain method
calls: ``reserve`` is atomic with respect to every other request without an
``asyncio.Lock``.  Keeping settlement synchronous also makes it impossible for
task cancellation to skip a refund (there is no ``await`` to be interrupted).
The quota is therefore per process; run one API worker per container.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class BudgetSnapshot:
    limit_bytes: int
    used_bytes: int
    reserved_bytes: int

    @property
    def remaining_bytes(self) -> int:
        return max(0, self.limit_bytes - self.used_bytes - self.reserved_bytes)

    def to_dict(self) -> dict[str, int]:
        return {
            "limit_bytes": self.limit_bytes,
            "used_bytes": self.used_bytes,
            "reserved_bytes": self.reserved_bytes,
            "remaining_bytes": self.remaining_bytes,
        }


class EgressLedger:
    """A single, process-wide egress quota."""

    def __init__(self, limit_bytes: int) -> None:
        if limit_bytes < 0:
            raise ValueError("limit_bytes must be >= 0")
        self._limit = limit_bytes
        self._used = 0
        self._reserved = 0
        self._next_ticket = 1

    @property
    def limit_bytes(self) -> int:
        return self._limit

    def snapshot(self) -> BudgetSnapshot:
        return BudgetSnapshot(
            limit_bytes=self._limit,
            used_bytes=self._used,
            reserved_bytes=self._reserved,
        )

    @property
    def remaining_bytes(self) -> int:
        return max(0, self._limit - self._used - self._reserved)

    def can_afford(self, amount: int) -> bool:
        return amount >= 0 and amount <= self.remaining_bytes

    def reserve(self, amount: int) -> int | None:
        """Reserve ``amount`` bytes atomically.

        Returns a ticket id, or ``None`` when the balance cannot cover a whole
        block.  Concurrent callers can never over-commit the quota.
        """
        if amount < 0:
            raise ValueError("amount must be >= 0")
        if amount > self._limit - self._used - self._reserved:
            return None
        self._reserved += amount
        ticket = self._next_ticket
        self._next_ticket += 1
        return ticket

    def settle(self, ticket: int, amount: int, *, charged_bytes: int) -> None:
        """Release a reservation, charging only ``charged_bytes`` to usage."""
        if amount < 0:
            raise ValueError("amount must be >= 0")
        if charged_bytes < 0 or charged_bytes > amount:
            raise ValueError("charged_bytes must be within [0, amount]")
        if amount > self._reserved:
            raise RuntimeError("settling more bytes than are reserved")
        self._reserved -= amount
        self._used += charged_bytes

    def refund(self, ticket: int, amount: int) -> None:
        """Release a reservation without charging anything."""
        self.settle(ticket, amount, charged_bytes=0)
