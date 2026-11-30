"""Unit tests for the egress ledger."""

from __future__ import annotations

import pytest

from app.budget import EgressLedger


def test_reserve_requires_whole_amount():
    ledger = EgressLedger(100)
    assert ledger.reserve(101) is None
    assert ledger.remaining_bytes == 100
    ticket = ledger.reserve(100)
    assert ticket is not None
    assert ledger.remaining_bytes == 0
    assert ledger.reserve(1) is None


def test_settle_partial_charges_used_and_refunds_rest():
    ledger = EgressLedger(100)
    ticket = ledger.reserve(40)
    ledger.settle(ticket, 40, charged_bytes=25)
    snapshot = ledger.snapshot()
    assert snapshot.used_bytes == 25
    assert snapshot.reserved_bytes == 0
    assert snapshot.remaining_bytes == 75


def test_refund_restores_full_reservation():
    ledger = EgressLedger(100)
    ticket = ledger.reserve(60)
    ledger.refund(ticket, 60)
    assert ledger.snapshot().remaining_bytes == 100
    assert ledger.snapshot().used_bytes == 0


def test_no_overdraft_from_partial_use():
    ledger = EgressLedger(100)
    first = ledger.reserve(80)
    assert first is not None
    assert ledger.reserve(30) is None
    ledger.settle(first, 80, charged_bytes=80)
    assert ledger.reserve(30) is None
    assert ledger.remaining_bytes == 20


def test_negative_and_invalid_operations():
    ledger = EgressLedger(10)
    with pytest.raises(ValueError):
        ledger.reserve(-1)
    ticket = ledger.reserve(10)
    with pytest.raises(ValueError):
        ledger.settle(ticket, 10, charged_bytes=11)
    with pytest.raises(ValueError):
        ledger.settle(ticket, 10, charged_bytes=-1)


def test_zero_budget_rejects_any_block():
    ledger = EgressLedger(0)
    assert ledger.reserve(1) is None
    assert ledger.remaining_bytes == 0


def test_remaining_never_negative():
    ledger = EgressLedger(5)
    ticket = ledger.reserve(5)
    assert ticket is not None
    ledger.settle(ticket, 5, charged_bytes=5)
    assert ledger.remaining_bytes == 0
