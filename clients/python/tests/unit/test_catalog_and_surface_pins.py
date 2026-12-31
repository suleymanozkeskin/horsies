"""Pin tests for frozen v10 public surface, catalog enums, defaults, stub surface, and packaging."""

from __future__ import annotations

import ast
import enum
import pathlib
import subprocess
import sys
import tomllib
from collections.abc import Callable
from datetime import timedelta
from typing import Literal, cast, get_args, get_origin, get_type_hints

import pytest

import perennial
import perennial._core as _core
from perennial import sets
from perennial._catalog import catalog as cat
from perennial._catalog import defaults as cat_defaults
from perennial._catalog import events as cat_events
from perennial._catalog import producer_metrics as cat_pm
from perennial._catalog import wire_ops as wo
from perennial.core import compile as compile_mod
from perennial.core import refusals as refusal_mod
# SAFETY: the test pins the behaviour of this private helper of the conftest: no public name exposes it
from tests.conftest import _admin_url_and_prefix  # pyright: ignore[reportPrivateUsage]
from tests.spec_paths import SPEC_ROOT

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]
_SPEC_STUB_DIR = SPEC_ROOT / 'python' / 'perennial'


def _extract_spec_exported_names() -> set[str]:
    names: set[str] = set()
    for pyi in sorted(_SPEC_STUB_DIR.glob('*.pyi')):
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


def _catalog_enum_classes() -> list[type[enum.Enum]]:
    seen: set[int] = set()
    out: list[type[enum.Enum]] = []
    for name, obj in sorted(vars(cat).items()):
        if isinstance(obj, type) and issubclass(obj, enum.Enum) and obj is not enum.Enum and not name.startswith('_'):
            if id(obj) not in seen:
                seen.add(id(obj))
                out.append(obj)
    return out


_CATALOG_ENUMS = _catalog_enum_classes()

_IN_SPEC_NOT_IN_CORE: dict[str, set[str]] = {
    # The core catalog does not name `create` and `check` as calls of a refusal yet.
    'CallName': {'CREATE', 'CHECK'},
    # Codes that the client gives before it calls the core.
    'InvalidCallCode': {'CALLER_TRANSACTION_NOT_OPEN', 'TEXT_NOT_UTF8', 'WORKER_ENTRY_NOT_RERUNNABLE'},
}
"""Names that the v10 public enum has and the generated core catalog has not yet. The test fails when the core catalog adds one."""
_IN_CORE_NOT_IN_SPEC: dict[str, set[str]] = {
    # Codes of other clients (a panic strategy; an option that a typed schedule target does not take;
    # a part of a microsecond, an execution word that does not fit a body, a configuration key that no field has),
    # and the guards of the core that no client can meet.
    'CheckProblemCode': {
        'BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND',
        'PANIC_STRATEGY_IS_ABORT',
        'SCHEDULE_OPTION_NOT_FOR_TARGET',
        'DURATION_NOT_WHOLE_MICROSECONDS',
        'EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT',
        'EXECUTION_MODE_BODY_KIND_MISMATCH',
        'CONFIG_KEY_UNKNOWN',
        'WORKFLOW_NAME_REPEATED',
        'RUN_LIMIT_SCOPE_INVALID',
        'DEFINITION_NOT_LISTED',
        'IMPLEMENTATION_NOT_LISTED',
        'RETRY_WAIT_COUNT_MISMATCH',
        'OBSERVED_RUN_NOT_IN_DEFINITIONS',
    },
}
"""Names that the generated core catalog has and the v10 public enum has not. The test fails when the core catalog removes one."""


def test_public_surface_exact_match() -> None:
    """Every public name of the v10 stubs is exported by `perennial` or by `perennial.sets`, with zero missing and zero extra
    names in the root."""
    expected = _extract_spec_exported_names() - set(sets.__all__)
    assert len(expected) > 540
    # `sets` is the module of the exact sets, which the root exports beside its names.
    actual = set(perennial.__all__) - {'__version__', 'sets'}
    assert expected - actual == set(), f'missing names: {sorted(expected - actual)}'
    assert actual - expected == set(), f'extra names: {sorted(actual - expected)}'
    for name in sorted(expected):
        # kein-slop: ignore[no-dynamic-getattr] -- the names come from the v10 stubs: the test checks that each one exists on the module
        assert hasattr(perennial, name), f'Perennial missing runtime attribute {name}'


def test_py_typed_marker_and_packaging_extras() -> None:
    """Package includes PEP 561 `py.typed` marker and declares psycopg optional extras in pyproject.toml."""
    assert (_PY_CLIENT_DIR / 'perennial' / 'py.typed').is_file()
    pyproject = tomllib.loads((_PY_CLIENT_DIR / 'pyproject.toml').read_text(encoding='utf-8'))
    project = pyproject['project']
    assert project['name'] == 'perennial-engine'
    deps = list(project.get('dependencies', []))
    opt = dict(project.get('optional-dependencies', {}))
    all_deps = deps + [d for group in opt.values() for d in group]
    assert any('psycopg' in d for d in all_deps)


@pytest.mark.parametrize('enum_cls', _CATALOG_ENUMS, ids=[c.__name__ for c in _CATALOG_ENUMS])
def test_catalog_enum_has_no_aliases_and_prints_code_value(enum_cls: type[enum.Enum]) -> None:
    """No generated catalog enum defines aliases, every member value is non-empty, and re-exports match."""
    member_map = enum_cls.__members__
    canonical_values = [m.value for m in enum_cls]
    assert len(member_map) == len(canonical_values), f'{enum_cls.__name__} contains aliases'
    assert len(canonical_values) > 0
    for member in enum_cls:
        assert isinstance(member.value, str) and member.value
        assert member.value in repr(member)
    # kein-slop: ignore[no-dynamic-getattr] -- the catalog enum name is looked up on the public module: some catalog enums have no public twin
    if hasattr(perennial, enum_cls.__name__):
        # kein-slop: ignore[no-dynamic-getattr] -- the catalog enum name is looked up on the public module
        pub_cls = getattr(perennial, enum_cls.__name__)
        # The public enum of the v10 client is its own class; the catalog enum is the internal form of the wire.
        public = {m.name: m.value for m in pub_cls}
        wire = {m.name: m.value for m in enum_cls}
        assert {k: v for k, v in public.items() if k in wire} == {k: v for k, v in wire.items() if k in public}
        assert set(public) - set(wire) == _IN_SPEC_NOT_IN_CORE.get(enum_cls.__name__, set())
        assert set(wire) - set(public) == _IN_CORE_NOT_IN_SPEC.get(enum_cls.__name__, set())


def test_core_stub_names_match_built_extension() -> None:
    """`perennial/_core.pyi` declares the same top-level symbols as the compiled `_core` extension module."""
    stub_path = _PY_CLIENT_DIR / 'perennial' / '_core.pyi'
    tree = ast.parse(stub_path.read_text(encoding='utf-8'))
    stub_names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if not node.name.startswith('__'):
                stub_names.add(node.name)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if not node.target.id.startswith('__'):
                stub_names.add(node.target.id)
    runtime_names = {n for n in dir(_core) if not n.startswith('__')}
    assert stub_names == runtime_names


def test_wire_operations_catalog_refusals_valid() -> None:
    """Every operation in generated `_catalog/wire_ops.py` names valid `RefusalCode` entries."""
    assert len(wo.OPERATIONS) > 0
    known_codes = set(cat.RefusalCode)
    seen: set[cat.RefusalCode] = set()
    for op_name, spec in wo.OPERATIONS.items():
        assert isinstance(op_name, str) and op_name
        for code in spec.refusals:
            seen.add(cat.RefusalCode(code))
    assert seen.issubset(known_codes)
    # SAFETY: the test pins that the private set of payload-free refusal classes is populated
    assert len(refusal_mod._NO_PAYLOAD_CLASSES) > 0  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    'checker',
    [
        pytest.param(lambda: perennial.Database(url='postgresql://user:pass@127.0.0.1:55433/db'), id='database_defaults'),
        pytest.param(perennial.Cluster, id='cluster_defaults'),
        pytest.param(lambda: perennial.WorkflowPolicy(wake_up_crash_limit=cat_defaults.DEFAULT_WAKE_UP_CRASH_LIMIT), id='workflow_policy_defaults'),
        pytest.param(
            lambda: perennial.Worker(
                'w1',
                shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
            ),
            id='worker_defaults',
        ),
        pytest.param(perennial.Scheduler, id='scheduler_defaults'),
    ],
)
def test_config_defaults_pinned_to_catalog(
    checker: Callable[[], perennial.Database | perennial.Cluster | perennial.WorkflowPolicy | perennial.Worker | perennial.Scheduler],
) -> None:
    """Every v9 config dataclass takes its defaults from generated `_catalog/defaults.py`."""
    obj = checker()
    database = perennial.Database(url='postgresql://user:pass@127.0.0.1:55433/db')
    micros = timedelta(microseconds=1)
    days = timedelta(days=1)
    match obj:
        case perennial.Database():
            compiled = compile_mod.compile_database_config(obj)
            assert compiled['pool_size'] == cat_defaults.DATABASE_POOL_SIZE
            assert compiled['acquire_timeout_us'] == cat_defaults.DATABASE_ACQUIRE_TIMEOUT // micros
            assert compiled['recycle_after_us'] == cat_defaults.DATABASE_RECYCLE_AFTER // micros
            assert compiled['tcp_user_timeout_us'] == cat_defaults.DATABASE_TCP_USER_TIMEOUT // micros
        case perennial.Cluster():
            app_defs = compile_mod.compile_app_definitions(perennial.Definitions(cluster=obj))
            # SAFETY: `compile_app_definitions` gives the cluster settings as a bridge mapping that the core reads by key.
            settings = cast('dict[str, object]', app_defs['cluster_settings'])
            assert settings['stored_value_limit'] == {'kind': 'AT_MOST_BYTES', 'bytes': cat_defaults.CLUSTER_STORED_VALUE_LIMIT_BYTES}
            assert settings['request_record_days'] == cat_defaults.CLUSTER_REPEAT_RECORDS // days
            assert settings['worker_snapshot_days'] == cat_defaults.CLUSTER_WORKER_SNAPSHOTS // days
            assert settings['incident_record_days'] == cat_defaults.CLUSTER_INCIDENT_RECORDS // days
            assert settings['batches_at_once'] == cat_defaults.CLUSTER_BATCHES_AT_ONCE
            assert settings['lock_entries_for_other_apps'] == cat_defaults.CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS
        case perennial.WorkflowPolicy():
            config = compile_mod.compile_client_config(
                database=database,
                worker=perennial.Worker('w1', workflows=obj),
                scheduler=None,
                app_databases=(),
                telemetry=perennial.Telemetry(),
                refuse_sends_and_starts=False,
            )
            # SAFETY: `compile_client_config` gives the worker as a bridge mapping that the core reads by key.
            worker = cast('dict[str, object]', config['worker'])
            # SAFETY: the compiled worker gives its workflow policy as a bridge mapping that the core reads by key.
            workflows = cast('dict[str, object]', worker['workflows'])
            assert workflows['wake_up_crash_limit'] == cat_defaults.DEFAULT_WAKE_UP_CRASH_LIMIT
            assert workflows['wake_up_time_limit_us'] == cat_defaults.WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT // micros
            assert workflows['wake_up_time_slice_us'] == cat_defaults.WORKFLOW_POLICY_WAKE_UP_TIME_SLICE // micros
            assert workflows['linger_us'] == cat_defaults.WORKFLOW_POLICY_LINGER // micros
        case perennial.Worker():
            config = compile_mod.compile_client_config(
                database=database,
                worker=obj,
                scheduler=None,
                app_databases=(),
                telemetry=perennial.Telemetry(),
                refuse_sends_and_starts=False,
            )
            # SAFETY: `compile_client_config` gives the worker as a bridge mapping that the core reads by key.
            worker = cast('dict[str, object]', config['worker'])
            assert worker['claim_lease_us'] == cat_defaults.WORKER_CLAIM_LEASE // micros
            assert worker['beat_interval_us'] == cat_defaults.WORKER_BEAT_INTERVAL // micros
            assert worker['self_stop_after_us'] == cat_defaults.WORKER_SELF_STOP_AFTER // micros
            assert worker['liveness_margin_us'] == cat_defaults.WORKER_LIVENESS_MARGIN // micros
            assert worker['shutdown_wait_limit_us'] == cat_defaults.WORKER_SHUTDOWN_WAIT_LIMIT // micros
        case perennial.Scheduler():
            config = compile_mod.compile_client_config(
                database=database,
                worker=None,
                scheduler=obj,
                app_databases=(),
                telemetry=perennial.Telemetry(),
                refuse_sends_and_starts=False,
            )
            # SAFETY: `compile_client_config` gives the scheduler as a bridge mapping that the core reads by key.
            scheduler = cast('dict[str, object]', config['scheduler'])
            assert scheduler['check_interval_us'] == cat_defaults.SCHEDULER_CHECK_INTERVAL // micros


def test_core_public_constants_and_process_loss_codes() -> None:
    """Core catalog constants, `PROCESS_LOSS_CODES`, `CallName`, and `SUPPORTED_EXECUTION_KINDS` match."""
    assert cat_defaults.WORKFLOW_MAX_STEPS_PER_SEGMENT == 1000
    assert cat_defaults.GRAPH_BLUEPRINT_DATA_VERSION == 6
    assert isinstance(perennial.PROCESS_LOSS_CODES, tuple)
    assert len(perennial.PROCESS_LOSS_CODES) == 12
    assert all(isinstance(code, perennial.BuiltInCode) for code in perennial.PROCESS_LOSS_CODES)
    assert perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER in perennial.PROCESS_LOSS_CODES
    assert perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP in perennial.PROCESS_LOSS_CODES
    assert perennial.BuiltInCode.NEIGHBOUR_STUCK in perennial.PROCESS_LOSS_CODES
    assert len(list(perennial.CallName)) == 68
    assert len(perennial.SUPPORTED_EXECUTION_KINDS) == 3
    assert perennial.StateChangeCause.REFUSED_BY_RUN_LIMIT.value == 'REFUSED_BY_RUN_LIMIT'

    retry = perennial.Retry.fixed(max_attempts=3, delay=timedelta(seconds=2), on=perennial.PROCESS_LOSS_CODES)
    # SAFETY: `_max_attempts` is the stored form of the `max_attempts` argument; no public reader exists
    assert retry._max_attempts == 3  # pyright: ignore[reportPrivateUsage]


def test_fire_refusal_code_has_the_codes_of_the_list_of_the_fires_and_of_the_feed() -> None:
    codes = {code.value for code in perennial.FireRefusalCode}
    assert codes == set(get_args(get_type_hints(wo.ListScheduleFiresAnsEntriesItemKindRefused)['cause']))
    assert codes == set(get_args(cat_events.FireRefusalNotice.__value__))


# SAFETY: a type hint has no type of its own; `get_origin` and `get_args` read any hint, and a hint with no `Literal` gives no text.
def _texts_of(hint: object) -> set[str]:
    """The texts of each `Literal` in the type `hint`, also inside a union or a sequence."""
    if get_origin(hint) is Literal:
        return {text for text in get_args(hint) if isinstance(text, str)}
    return {text for part in get_args(hint) for text in _texts_of(part)}


@pytest.mark.parametrize(
    ('public', 'answer', 'member'),
    [
        (perennial.CancelScope, wo.CancelTaskRunReq, 'scope'),
        (perennial.CodecRole, wo.ReadTaskStateAnsRunIdempotencyKeyErasedErased, 'role'),
        (perennial.EndedBy, wo.ReadTaskStateAnsStateEndedEnd, 'ended_by'),
        (perennial.HealthCheckName, wo.ReadHealthAnsChecksItem, 'name'),
        (perennial.HealthCheckStatus, wo.ReadHealthAnsChecksItem, 'status'),
        (perennial.NoSourceCause, wo.CheckLiveAnsProblemsProblemsItemLocationNoSource, 'cause'),
        (perennial.PauseReason, wo.ReadWorkflowStateAnsRun, 'pause_reason'),
        (perennial.QuarantineReason, wo.ReadWorkflowStateAnsRunQuarantine, 'reason'),
        (perennial.ReplayCouldNotTestReason, wo.ReplayTestAnsCouldNotTestItem, 'reason'),
        (perennial.ReplyNotComingCause, wo.WaitReplyAnsNotComing, 'cause'),
        (perennial.RunForm, wo.ListLimitRunsAnsRunsItemSummary, 'form'),
        (perennial.RunningSteps, wo.CancelWorkflowRunReq, 'running_steps'),
        (perennial.ScheduleOwner, wo.ReadScheduleStateAns, 'owner'),
        (perennial.ScheduleStateCode, wo.ReadScheduleStateAns, 'state'),
        (perennial.StepKind, wo.ReadStepsAnsItemsItem, 'kind'),
        (perennial.StepStateCode, wo.ReadStepsAnsItemsItem, 'state'),
    ],
    ids=lambda value: value.__name__ if isinstance(value, type) else str(value),
)
def test_a_public_enum_has_the_texts_of_the_core_and_no_other(public: type[enum.Enum], answer: type, member: str) -> None:
    """The enum is written by hand, and the texts of the record are generated from the core."""
    assert {one.value for one in public} == _texts_of(get_type_hints(answer)[member])


def test_the_timeout_codes_are_the_two_ends_of_an_attempt_over_its_timeout() -> None:
    """`TIMEOUT_CODES` holds exactly the two codes, and a retry policy takes them."""
    assert perennial.TIMEOUT_CODES == (perennial.BuiltInCode.TASK_TIMEOUT, perennial.BuiltInCode.TASK_STUCK)
    assert not set(perennial.TIMEOUT_CODES) & set(perennial.PROCESS_LOSS_CODES)

    @perennial.task(
        'retried_after_every_timeout', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=1),
        retry=perennial.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(*perennial.TIMEOUT_CODES,)),
    )
    async def retried_after_every_timeout(attempt: perennial.AsyncAttempt, input: str) -> perennial.TaskResult[str]:
        return perennial.Ok(input)

    checked = perennial.check(perennial.Definitions(tasks=(retried_after_every_timeout,)))
    assert isinstance(checked, perennial.Ok), checked


def test_producer_metrics_and_protocol_catalog_pins() -> None:
    """Generated producer metrics, event schemas, protocol numbers, and baseline SQL files are populated."""
    assert cat_pm.TASK_SENT_NAME
    assert cat_pm.WORKFLOW_STARTED_NAME
    assert cat_pm.TASK_SEND_DURATION_NAME
    assert cat_pm.WORKFLOW_START_DURATION_NAME
    assert cat_pm.TASK_ATTRIBUTE and cat_pm.QUEUE_ATTRIBUTE and cat_pm.RESULT_ATTRIBUTE and cat_pm.WORKFLOW_ATTRIBUTE
    assert len(cat_pm.TASK_SEND_DURATION_BUCKET_BOUNDS_SECONDS) > 0
    assert len(cat_pm.WORKFLOW_START_DURATION_BUCKET_BOUNDS_SECONDS) > 0
    assert len(cat_events.EVENT_TYPES) >= 1
    assert cat_events.EVENT_CONTRACT_VERSION >= 1

    proto = _core.protocol_numbers()
    assert proto.protocol_version >= 14
    exit_codes = {
        proto.bad_arguments_exit_code,
        proto.boot_failed_exit_code,
        proto.core_stopped_exit_code,
        proto.parent_gone_exit_code,
        proto.bad_parent_frame_exit_code,
        proto.reparent_failed_exit_code,
    }
    assert len(exit_codes) == 6

    sql_files = _core.baseline_sql_files()
    assert len(sql_files) >= 6
    assert all(isinstance(name, str) and isinstance(body, str) and body for name, body in sql_files)


def test_import_footprint_starts_no_core_and_loads_no_optional_drivers() -> None:
    """Importing `perennial` in a fresh interpreter starts no Tokio runtime and imports no optional DB drivers."""
    code = (
        'import sys, perennial, perennial._core as c; '
        'assert c.core_state() == "not_started", c.core_state(); '
        'assert "sqlalchemy" not in sys.modules; '
        'assert "asyncpg" not in sys.modules; '
        'assert "psycopg" not in sys.modules; '
        'print("OK")'
    )
    res = subprocess.run(
        [sys.executable, '-c', code],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f'footprint check failed:\n{res.stdout}\n{res.stderr}'
    assert res.stdout.strip() == 'OK'


@pytest.mark.parametrize(
    ('env_url', 'env_prefix', 'expect_error', 'expected_prefix'),
    [
        pytest.param('postgresql://postgres@127.0.0.1:55433/postgres', None, None, 'perennial_py_', id='default_prefix_when_unset'),
        pytest.param('postgresql://postgres@127.0.0.1:55433/postgres', 'custom_1_', None, 'custom_1_', id='valid_custom_prefix'),
        pytest.param('postgresql://postgres@127.0.0.1:55433/postgres', '', RuntimeError, None, id='empty_prefix_rejected'),
        pytest.param('postgresql://postgres@127.0.0.1:55433/postgres', 'bad-prefix!', RuntimeError, None, id='invalid_char_prefix_rejected'),
        pytest.param('postgresql://postgres@127.0.0.1:5432/postgres', 'perennial_py_', RuntimeError, None, id='port_5432_refused'),
        pytest.param('postgresql://postgres@localhost/postgres', 'perennial_py_', RuntimeError, None, id='default_localhost_port_refused'),
    ],
)
def test_session_database_fixture_url_and_prefix_guards(
    monkeypatch: pytest.MonkeyPatch,
    env_url: str,
    env_prefix: str | None,
    expect_error: type[Exception] | None,
    expected_prefix: str | None,
) -> None:
    """Test DB helper refuses port 5432 / bad prefixes and defaults prefix to `perennial_py_`."""
    monkeypatch.setenv('PERENNIAL_TEST_DATABASE_URL', env_url)
    if env_prefix is None:
        monkeypatch.delenv('PERENNIAL_TEST_DATABASE_PREFIX', raising=False)
    else:
        monkeypatch.setenv('PERENNIAL_TEST_DATABASE_PREFIX', env_prefix)
    if expect_error is not None:
        with pytest.raises(expect_error):
            _admin_url_and_prefix()
    else:
        url, prefix = _admin_url_and_prefix()
        assert url == env_url
        assert prefix == expected_prefix


def test_signal_refusal_alias_names_resolve() -> None:
    """Every member of the signal target alias in `_outcomes` is bound; an unbound name raises `NameError`, and an ended
    run is answered by `RunAlreadyEnded`."""
    import perennial._outcomes as outcomes_module

    # SAFETY: `_SignalTarget` is a private `type` alias; `__value__` is its aliased union, `__args__` the union members
    members = outcomes_module._SignalTarget.__value__  # pyright: ignore[reportPrivateUsage, reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
    # SAFETY: `members` is the union read above, so `__args__` exists
    assert 'RunAlreadyEnded' in repr(members.__args__)  # pyright: ignore[reportUnknownMemberType]
    assert perennial.RunAlreadyEnded.__name__ == 'RunAlreadyEnded'


def test_python_tests_have_no_absolute_spec_paths() -> None:
    tests_dir = pathlib.Path(__file__).resolve().parents[1]
    targets = (
        tests_dir / 'typing' / 'test_spec_typecheck.py',
        tests_dir / 'integration' / 'test_spec_fixtures_check.py',
        tests_dir / 'unit' / 'test_catalog_and_surface_pins.py',
        tests_dir / 'spec_programs_support.py',
    )
    needle = '/' + 'Users/'
    offenders = [str(path.relative_to(tests_dir)) for path in targets if needle in path.read_text(encoding='utf-8')]
    assert offenders == [], f'absolute spec paths remain in: {offenders}'
