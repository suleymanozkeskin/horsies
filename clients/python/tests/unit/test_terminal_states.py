"""Unit tests for terminal state frozensets and is_terminal properties."""

from __future__ import annotations

import pytest

from horsies.core.types.status import TaskStatus, TASK_TERMINAL_STATES
from horsies.core.models.workflow import (
    RunState,
    GraphNodeStatus,
    RUN_TERMINAL_STATES,
    WORKFLOW_NODE_TERMINAL_STATES,
)
from tests.baseline_sql import installed_function


@pytest.mark.unit
class TestTaskStatusTerminal:
    """Tests for TaskStatus terminal states."""

    def test_terminal_members(self) -> None:
        """is_terminal returns True for each terminal member."""
        assert TaskStatus.COMPLETED.is_terminal is True
        assert TaskStatus.FAILED.is_terminal is True
        assert TaskStatus.CANCELLED.is_terminal is True
        assert TaskStatus.EXPIRED.is_terminal is True

    def test_non_terminal_members(self) -> None:
        """is_terminal returns False for each non-terminal member."""
        assert TaskStatus.PENDING.is_terminal is False
        assert TaskStatus.CLAIMED.is_terminal is False
        assert TaskStatus.RUNNING.is_terminal is False

    def test_frozenset_contents(self) -> None:
        """Frozenset contains exactly the expected terminal states."""
        assert TASK_TERMINAL_STATES == frozenset({
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
            TaskStatus.EXPIRED,
        })

    def test_exhaustiveness(self) -> None:
        """Every TaskStatus member is either terminal or non-terminal."""
        for member in TaskStatus:
            assert isinstance(member.is_terminal, bool)
        # All members accounted for
        terminal = {m for m in TaskStatus if m.is_terminal}
        non_terminal = {m for m in TaskStatus if not m.is_terminal}
        assert terminal | non_terminal == set(TaskStatus)
        assert terminal & non_terminal == set()

    def test_is_terminal_matches_frozenset(self) -> None:
        """is_terminal property agrees with TASK_TERMINAL_STATES membership."""
        for member in TaskStatus:
            assert member.is_terminal == (member in TASK_TERMINAL_STATES)

    def test_frozenset_is_immutable(self) -> None:
        """Frozenset cannot be modified."""
        with pytest.raises(AttributeError):
            TASK_TERMINAL_STATES.add(TaskStatus.PENDING)  # type: ignore[attr-defined]


@pytest.mark.unit
class TestWorkflowStatusTerminal:
    """Tests for RunState terminal states."""

    def test_terminal_members(self) -> None:
        """is_terminal returns True for each terminal member."""
        assert RunState.COMPLETED.is_terminal is True
        assert RunState.FAILED.is_terminal is True
        assert RunState.CANCELLED.is_terminal is True
        assert RunState.EXPIRED.is_terminal is True

    def test_expired_status_notifies_result_waiters(self) -> None:
        sql = installed_function('horsies_notify_run_status_change')
        assert "'COMPLETED', 'FAILED', 'CANCELLED', 'PAUSED', 'EXPIRED'" in sql

    def test_non_terminal_members(self) -> None:
        """is_terminal returns False for each non-terminal member."""
        assert RunState.ACTIVE.is_terminal is False
        assert RunState.PAUSED.is_terminal is False

    def test_frozenset_contents(self) -> None:
        """Frozenset contains exactly the expected terminal states."""
        assert RUN_TERMINAL_STATES == frozenset({
            RunState.COMPLETED,
            RunState.FAILED,
            RunState.CANCELLED,
            RunState.EXPIRED,
        })

    def test_exhaustiveness(self) -> None:
        """Every RunState member is either terminal or non-terminal."""
        for member in RunState:
            assert isinstance(member.is_terminal, bool)
        terminal = {m for m in RunState if m.is_terminal}
        non_terminal = {m for m in RunState if not m.is_terminal}
        assert terminal | non_terminal == set(RunState)
        assert terminal & non_terminal == set()

    def test_is_terminal_matches_frozenset(self) -> None:
        """is_terminal property agrees with RUN_TERMINAL_STATES membership."""
        for member in RunState:
            assert member.is_terminal == (member in RUN_TERMINAL_STATES)

    def test_frozenset_is_immutable(self) -> None:
        """Frozenset cannot be modified."""
        with pytest.raises(AttributeError):
            RUN_TERMINAL_STATES.add(RunState.ACTIVE)  # type: ignore[attr-defined]


@pytest.mark.unit
class TestWorkflowNodeStatusTerminal:
    """Tests for GraphNodeStatus terminal states."""

    def test_terminal_members(self) -> None:
        """is_terminal returns True for each terminal member."""
        assert GraphNodeStatus.COMPLETED.is_terminal is True
        assert GraphNodeStatus.FAILED.is_terminal is True
        assert GraphNodeStatus.SKIPPED.is_terminal is True

    def test_non_terminal_members(self) -> None:
        """is_terminal returns False for each non-terminal member."""
        assert GraphNodeStatus.PENDING.is_terminal is False
        assert GraphNodeStatus.READY.is_terminal is False
        assert GraphNodeStatus.ENQUEUED.is_terminal is False
        assert GraphNodeStatus.RUNNING.is_terminal is False

    def test_frozenset_contents(self) -> None:
        """Frozenset contains exactly the expected terminal states."""
        assert WORKFLOW_NODE_TERMINAL_STATES == frozenset({
            GraphNodeStatus.COMPLETED,
            GraphNodeStatus.FAILED,
            GraphNodeStatus.SKIPPED,
        })

    def test_exhaustiveness(self) -> None:
        """Every GraphNodeStatus member is either terminal or non-terminal."""
        for member in GraphNodeStatus:
            assert isinstance(member.is_terminal, bool)
        terminal = {m for m in GraphNodeStatus if m.is_terminal}
        non_terminal = {m for m in GraphNodeStatus if not m.is_terminal}
        assert terminal | non_terminal == set(GraphNodeStatus)
        assert terminal & non_terminal == set()

    def test_is_terminal_matches_frozenset(self) -> None:
        """is_terminal property agrees with WORKFLOW_NODE_TERMINAL_STATES membership."""
        for member in GraphNodeStatus:
            assert member.is_terminal == (member in WORKFLOW_NODE_TERMINAL_STATES)

    def test_frozenset_is_immutable(self) -> None:
        """Frozenset cannot be modified."""
        with pytest.raises(AttributeError):
            WORKFLOW_NODE_TERMINAL_STATES.add(GraphNodeStatus.PENDING)  # type: ignore[attr-defined]
