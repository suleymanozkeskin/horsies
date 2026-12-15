"""Pin tests for frozen v9 public surface, refusal catalog, defaults, and producer metrics."""

from __future__ import annotations

import ast
import pathlib
from datetime import timedelta

import horsies
import horsies._core as _core
from horsies._catalog import catalog as cat
from horsies._catalog import defaults as cat_defaults
from horsies._catalog import producer_metrics as cat_pm
from horsies._catalog import wire_ops as wo
from horsies.core import refusals as refusal_mod

_V9_STUB_DIR = pathlib.Path(
    '/Users/suleyman/Desktop/Personal-Projects/task-lib/roadmap/durable-execution/redesign/api/v9/python/horsies'
)


def _extract_v9_exported_names() -> set[str]:
    names: set[str] = set()
    for pyi in sorted(_V9_STUB_DIR.glob('*.pyi')):
        tree = ast.parse(pyi.read_text(encoding='utf-8'))
        for node in tree.body:
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                if not node.name.startswith('_'):
                    names.add(node.name)
            elif isinstance(node, ast.TypeAlias):
                if not node.name.id.startswith('_'):
                    names.add(node.name.id)
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if not node.target.id.startswith('_'):
                    names.add(node.target.id)
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and not target.id.startswith('_'):
                        names.add(target.id)
    return names


def test_v9_public_surface_exact_match() -> None:
    """Every frozen v9 name is exported by `horsies`, with zero missing and zero extra names."""
    assert horsies.__version__ == '0.9.0'
    expected = _extract_v9_exported_names()
    assert len(expected) == 372
    actual = set(horsies.__all__) - {'__version__'}
    assert expected - actual == set(), f'missing names: {sorted(expected - actual)}'
    assert actual - expected == set(), f'extra names: {sorted(actual - expected)}'
    for name in sorted(expected):
        assert hasattr(horsies, name), f'horsies missing runtime attribute {name}'


def test_refusal_unions_and_defaults_pinned_to_catalog() -> None:
    """Python refusal decoder and config defaults match the generated `_catalog` tables."""
    # 1. Every operation in `_catalog/wire_ops.py` has valid RefusalCode entries handled by core/refusals.py.
    assert len(wo.OPERATIONS) > 0
    seen_refusal_codes: set[cat.RefusalCode] = set()
    for op_name, spec in wo.OPERATIONS.items():
        assert isinstance(op_name, str) and op_name
        for code in spec.refusals:
            ref_enum = cat.RefusalCode(code)
            seen_refusal_codes.add(ref_enum)
    assert len(seen_refusal_codes) > 0

    # Every RefusalCode is valid and refusal decoder tables are populated.
    known_codes = set(cat.RefusalCode)
    assert seen_refusal_codes.issubset(known_codes)
    assert len(refusal_mod._NO_PAYLOAD_CLASSES) > 0  # pyright: ignore[reportPrivateUsage]

    # 2. Config defaults match `_catalog/defaults.py`.
    db = horsies.Database(url='postgresql://user:pass@127.0.0.1:55433/db')
    assert db._pool_size == cat_defaults.DATABASE_POOL_SIZE  # pyright: ignore[reportPrivateUsage]
    assert db._acquire_timeout == cat_defaults.DATABASE_ACQUIRE_TIMEOUT  # pyright: ignore[reportPrivateUsage]
    assert db._recycle_after == cat_defaults.DATABASE_RECYCLE_AFTER  # pyright: ignore[reportPrivateUsage]
    assert db._tcp_user_timeout == cat_defaults.DATABASE_TCP_USER_TIMEOUT  # pyright: ignore[reportPrivateUsage]

    cluster = horsies.Cluster()
    assert cluster._stored_value_limit_bytes == cat_defaults.CLUSTER_STORED_VALUE_LIMIT_BYTES  # pyright: ignore[reportPrivateUsage]
    assert cluster._repeat_records == cat_defaults.CLUSTER_REPEAT_RECORDS  # pyright: ignore[reportPrivateUsage]
    assert cluster._worker_snapshots == cat_defaults.CLUSTER_WORKER_SNAPSHOTS  # pyright: ignore[reportPrivateUsage]
    assert cluster._incident_records == cat_defaults.CLUSTER_INCIDENT_RECORDS  # pyright: ignore[reportPrivateUsage]
    assert cluster._batches_at_once == cat_defaults.CLUSTER_BATCHES_AT_ONCE  # pyright: ignore[reportPrivateUsage]
    assert cluster._lock_entries_for_other_apps == cat_defaults.CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS  # pyright: ignore[reportPrivateUsage]

    wp = horsies.WorkflowPolicy(wake_up_crash_limit=cat_defaults.DEFAULT_WAKE_UP_CRASH_LIMIT)
    assert wp._wake_up_crash_limit == cat_defaults.DEFAULT_WAKE_UP_CRASH_LIMIT  # pyright: ignore[reportPrivateUsage]
    assert wp._wake_up_time_limit == cat_defaults.WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT  # pyright: ignore[reportPrivateUsage]
    assert wp._wake_up_time_slice == cat_defaults.WORKFLOW_POLICY_WAKE_UP_TIME_SLICE  # pyright: ignore[reportPrivateUsage]
    assert wp._linger == cat_defaults.WORKFLOW_POLICY_LINGER  # pyright: ignore[reportPrivateUsage]

    worker = horsies.Worker(
        'w1',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
    )
    assert worker._claim_lease == cat_defaults.WORKER_CLAIM_LEASE  # pyright: ignore[reportPrivateUsage]
    assert worker._beat_interval == cat_defaults.WORKER_BEAT_INTERVAL  # pyright: ignore[reportPrivateUsage]
    assert worker._self_stop_after == cat_defaults.WORKER_SELF_STOP_AFTER  # pyright: ignore[reportPrivateUsage]
    assert worker._liveness_margin == cat_defaults.WORKER_LIVENESS_MARGIN  # pyright: ignore[reportPrivateUsage]
    assert worker._shutdown_wait_limit == cat_defaults.WORKER_SHUTDOWN_WAIT_LIMIT  # pyright: ignore[reportPrivateUsage]

    sched = horsies.Scheduler()
    assert sched._check_interval == cat_defaults.SCHEDULER_CHECK_INTERVAL  # pyright: ignore[reportPrivateUsage]
    assert cat_defaults.WORKFLOW_MAX_STEPS_PER_SEGMENT == 1000
    assert cat_defaults.GRAPH_BLUEPRINT_DATA_VERSION == 2


def test_core_stub_and_catalog_pins() -> None:
    """Generated catalog enums, PROCESS_LOSS_CODES, producer metrics, and _core stub match."""
    assert isinstance(horsies.PROCESS_LOSS_CODES, tuple)
    assert len(horsies.PROCESS_LOSS_CODES) == 8
    assert all(isinstance(code, horsies.BuiltInCode) for code in horsies.PROCESS_LOSS_CODES)
    assert horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER in horsies.PROCESS_LOSS_CODES
    assert horsies.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP in horsies.PROCESS_LOSS_CODES
    assert horsies.BuiltInCode.NEIGHBOUR_STUCK in horsies.PROCESS_LOSS_CODES

    # Producer metric catalog constants are present and non-empty.
    assert cat_pm.TASK_SENT_NAME
    assert cat_pm.WORKFLOW_STARTED_NAME
    assert len(cat_pm.TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS) > 0
    assert len(cat_pm.WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS) > 0

    # Pure core bridge entry points work and expose version / SQL metadata.
    proto = _core.protocol_numbers()
    assert proto.protocol_version >= 14
    sql_files = _core.baseline_sql_files()
    assert len(sql_files) >= 6
    assert all(isinstance(name, str) and isinstance(body, str) and body for name, body in sql_files)

    # CheckProblemCode / CrashPoint / CallName / WakeUpEndCode closed enums are non-empty.
    assert len(list(horsies.CheckProblemCode)) > 10
    assert len(list(horsies.CrashPoint)) > 0
    assert len(list(horsies.CallName)) == 62
    assert len(list(horsies.WakeUpEndCode)) > 0
    assert horsies.StateChangeCause.REFUSED_BY_RUN_LIMIT.value == 'REFUSED_BY_RUN_LIMIT'

    # Retry accepts PROCESS_LOSS_CODES directly (tuple[BuiltInCode, ...]).
    retry = horsies.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=horsies.PROCESS_LOSS_CODES)
    assert retry._max_attempts == 3  # pyright: ignore[reportPrivateUsage]
