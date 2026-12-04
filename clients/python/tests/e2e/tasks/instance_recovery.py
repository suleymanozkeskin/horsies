"""Recovery-mode app instance for e2e crash/stale-task tests.

Uses aggressive thresholds so reaper detects orphaned tasks in ~2-3 seconds
instead of the default 2-5 minutes.
"""

from __future__ import annotations
from datetime import timedelta
from typing import Any

import os

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode, CustomQueueConfig
from horsies.core.models.recovery import RecoveryConfig
from horsies.core.models.tasks import OperationalCode, RetryPolicy, TaskError
from horsies.core.types.result import Ok, Result
from horsies.core.models.workflow import TaskNode, GraphWorkflowSpec

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

RUNNING_STALE_THRESHOLD_MS = 34_000
CRASHED_WORKER_RECOVERY_GRACE_MS = 2_000
CHECK_INTERVAL_MS = 1_000
RECOVERY_MARGIN_S = 30.0
CRASH_RECOVERY_WAIT_S = (
    RUNNING_STALE_THRESHOLD_MS
    + CRASHED_WORKER_RECOVERY_GRACE_MS
    + CHECK_INTERVAL_MS
) / 1_000 + RECOVERY_MARGIN_S
"""Time for a crashed worker's RUNNING task to reach FAILED: the stale
threshold (34 s) + the recovery grace (2 s) + one reaper pass (1 s) = 37 s,
plus ``RECOVERY_MARGIN_S`` (30 s) for the new worker's start and the polling
loop = 67 s. A workflow adds its own recovery passes and the follow-on tasks,
which fit in the same margin."""

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name='default', priority=1, max_concurrency=5),
        CustomQueueConfig(name='recovery', priority=1, max_concurrency=1),
    ],
    database=PostgresConfig(
        database_url=DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    recovery=RecoveryConfig(
        runner_heartbeat_interval_ms=1_000,
        claimer_heartbeat_interval_ms=1_000,
        # The smallest threshold with fail_stale_running on and a connect
        # timeout of 1 s (set by `e2e_database_url`): twice the
        # regain overhead of 17 s.
        running_stale_threshold_ms=RUNNING_STALE_THRESHOLD_MS,
        claimed_stale_threshold_ms=2_000,
        # Small Case 1.7 grace so genuine crash recovery lands well within the
        # test's wait window (matches claimed_stale_threshold_ms here).
        crashed_worker_recovery_grace_ms=CRASHED_WORKER_RECOVERY_GRACE_MS,
        check_interval_ms=CHECK_INTERVAL_MS,
    ),
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app


def _workflow(*, name: str, tasks: list[TaskNode], **kwargs: Any) -> GraphWorkflowSpec[Any]:
    return app.workflow(
        name=name,
        nodes=tasks,
        definition_key=f'tests.e2e.tasks.instance_recovery.{name}.v1',
        **kwargs,
    )


# A helper that each test calls with its own nodes, not a builder that the
# worker's check can run: without the opt-out, the check refuses the module
# (HRS-030) and the worker exits before it is ready.
setattr(_workflow, '__horsies_no_check__', True)


@app.task(name='e2e_recovery_healthcheck', queue='default')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(name='e2e_recovery_slow', queue='default')
def slow_task(*, duration_ms: int) -> Result[str, TaskError]:
    """Long-running task for crash-while-RUNNING tests."""
    import time

    time.sleep(duration_ms / 1000)
    return Ok(f'slept_{duration_ms}')


@app.task(name='e2e_recovery_wf_step', queue='default')
def recovery_wf_step(*, step: str, delay_ms: int) -> Result[str, TaskError]:
    """Workflow step with configurable delay for crash-recovery tests."""
    import time

    time.sleep(delay_ms / 1000)
    return Ok(f'step_{step}_done')


DRAINING_TASK_MS = 60_000
"""How long the task of a draining node runs: longer than the test that
kills its worker."""


@app.task(
    name='e2e_recovery_drain_retried',
    queue='default',
    retry_policy=RetryPolicy.fixed([1], retry_for=[OperationalCode.WORKER_CRASHED]),
)
def drain_retried(*, delay_ms: int) -> Result[str, TaskError]:
    """Long-running task whose crash is retried (``WORKER_CRASHED`` in
    ``retry_for``), for the draining-node tests."""
    import time

    time.sleep(delay_ms / 1000)
    return Ok(f'drained_{delay_ms}')


# ---------------------------------------------------------------------------
# Workflow spec: crash-recovery DAG
#
#   A(50ms) → B(50ms) → C(60s)  ──→ E(50ms) → F(50ms)
#                      → D(60s)  ──/
#
# A, B complete fast on "default" queue.
# C, D are long-running (killed mid-flight) on "default" queue.
# E depends on C AND D with allow_failed_dependencies=True — runs after recovery
#   on "recovery" queue (max_concurrency=1).
# F depends on E, also on "recovery" queue — runs sequentially after E.
# ---------------------------------------------------------------------------

_node_a = TaskNode(function=recovery_wf_step, kwargs={'step': 'A', 'delay_ms': 50})
_node_b = TaskNode(function=recovery_wf_step, kwargs={'step': 'B', 'delay_ms': 50}, waits_for=[_node_a])
_node_c = TaskNode(function=recovery_wf_step, kwargs={'step': 'C', 'delay_ms': 60_000}, waits_for=[_node_b])
_node_d = TaskNode(function=recovery_wf_step, kwargs={'step': 'D', 'delay_ms': 60_000}, waits_for=[_node_b])
_node_e = TaskNode(
    function=recovery_wf_step,
    kwargs={'step': 'E', 'delay_ms': 50},
    waits_for=[_node_c, _node_d],
    allow_failed_dependencies=True,
    queue='recovery',
)
_node_f = TaskNode(
    function=recovery_wf_step,
    kwargs={'step': 'F', 'delay_ms': 50},
    waits_for=[_node_e],
    queue='recovery',
)


# Register tasks for worker subprocess discovery
app.discover_tasks(['tests.e2e.tasks.instance_recovery'])

spec_recovery_crash = _workflow(
    name='e2e_recovery_crash',
    tasks=[_node_a, _node_b, _node_c, _node_d, _node_e, _node_f],
)

# ---------------------------------------------------------------------------
# Workflow specs: one draining node each
#
# The workflow is cancelled while its one node runs, then the worker is
# killed. With the crash retried, the claim of the retry cancels it and the
# reaper's workflow recovery writes the node SKIPPED. With the default crash
# rule, the crash ends the task FAILED and phase-2 recovery writes the node
# FAILED.
# ---------------------------------------------------------------------------

spec_drain_retried = _workflow(
    name='e2e_recovery_drain_retried',
    tasks=[TaskNode(function=drain_retried, kwargs={'delay_ms': DRAINING_TASK_MS})],
)

spec_drain_default = _workflow(
    name='e2e_recovery_drain_default',
    tasks=[
        TaskNode(
            function=recovery_wf_step,
            kwargs={'step': 'drain', 'delay_ms': DRAINING_TASK_MS},
        ),
    ],
)
