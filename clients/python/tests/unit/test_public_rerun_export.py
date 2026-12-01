"""The rerun in the caller's transaction is part of the package's top-level
surface.

The pin is the export itself: `Horsies.rerun_task_in` is unusable without its
command, policy, result and error unions, so the whole surface must resolve
from `horsies` directly. A deep-module import path is not a public API.
"""

from __future__ import annotations

import pytest

import horsies
from horsies.core.history.rerun import operations
from horsies.core.send_in import rerun_types

pytestmark = pytest.mark.unit

OPERATION_EXPORTS = (
    'RerunCommand',
    'RerunEnqueuePolicy',
    'NotEligibleReason',
)

TYPE_EXPORTS = tuple(rerun_types.__all__)

CATALOG_EXPORTS = (
    'RerunInErrorCode',
    'TransactionNotUsableReason',
    'TaskAbsenceReason',
    'ClientFamily',
    'InputDisposition',
)

REMOVED = (
    'rerun_task_in_async',
    'rerun_with_trace',
    'rerun_with_trace_async',
    'RerunOutcome',
    'RerunKeyReplay',
    'TransactionNotUsable',
    'RerunInIdMintRefused',
)


def test_every_operation_name_is_exported_and_is_the_operations_object() -> None:
    for name in OPERATION_EXPORTS:
        assert name in horsies.__all__, name
        assert getattr(horsies, name) is getattr(operations, name), name


def test_every_rerun_type_is_exported_and_is_the_types_object() -> None:
    for name in TYPE_EXPORTS:
        assert name in horsies.__all__, name
        assert getattr(horsies, name) is getattr(rerun_types, name), name


def test_the_catalog_names_are_exported() -> None:
    for name in CATALOG_EXPORTS:
        assert name in horsies.__all__, name
        assert hasattr(horsies, name), name


@pytest.mark.parametrize('name', REMOVED)
def test_a_removed_name_is_not_exported(name: str) -> None:
    assert name not in horsies.__all__
    assert not hasattr(horsies, name)


def test_the_error_union_covers_every_error_class() -> None:
    """A new error class must join the union before it can ship."""
    union_members = set(horsies.RerunInError.__value__.__args__[0].__value__.__args__) | set(
        horsies.RerunInError.__value__.__args__[1].__value__.__args__
    )
    exported_errors = {
        getattr(horsies, name)
        for name in horsies.__all__
        if name.startswith('RerunIn')
        and not name.startswith('RerunInput')
        and not name.endswith(('Error', 'ErrorCode', 'CheckError', 'StatementError'))
    }
    assert union_members == exported_errors


def test_the_refusal_union_covers_every_refusal_class() -> None:
    refusals = {
        horsies.RerunSourceLive,
        horsies.RerunSourceAbsent,
        horsies.RerunSourceCorrupt,
        horsies.RerunNotEligible,
        horsies.RerunInputUnavailable,
        horsies.RerunInputCorrupt,
        horsies.RerunKeyConflict,
        horsies.RerunRetentionClassNotRegistered,
    }
    assert set(horsies.RerunRefused.__value__.__args__) == refusals


def test_the_applied_union_covers_every_applied_class() -> None:
    assert set(horsies.RerunApplied.__value__.__args__) == {
        horsies.RerunEnqueued,
        horsies.RerunKeyReplayed,
    }
