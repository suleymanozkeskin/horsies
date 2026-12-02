"""Unit tests of the release-line rows: one test per verdict path, the helpers
that parse or decide, and the product constants the rows mirror."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest

from faults.tier1.harness.invariants import (
    ExitExpectation,
    WorkerExitObservation,
    check_worker_exits,
)
from faults.tier1.harness.release_line import (
    VERIFIER_DEFECT_EXIT_CODE,
    LineBuild,
    LineRowAbsent,
    LineTableAbsent,
    StoredLine,
    UpgradeReport,
    VerifiedTask,
    VerifyReport,
    VerifyRequest,
    build_venv,
    database_url,
    parse_upgrade_outcome,
    parse_upgrade_report,
    parse_worker_start_cause,
    row_database_name,
)
from faults.tier1.harness.release_line_verdicts import (
    CommandExited,
    CommandNotStarted,
    CommandRunning,
    DrainLossExit,
    HandshakeObservation,
    InstallAdmitted,
    InstallNotRun,
    InstallRefused,
    KeepHolding,
    L29Observation,
    L29OlderBuildObservation,
    L31Observation,
    L32MigratingObservation,
    L32WaitObservation,
    L33Exit79Reason,
    L33Gate,
    L33Observation,
    L34Observation,
    L35Kind,
    L35SharedObservation,
    L35SubcaseObservation,
    OpenHoldEnd,
    SendInAnswer,
    SendOutcome,
    SendRecord,
    SendWindow,
    TaskEnd,
    classify_send_window,
    completed_once,
    completed_once_by,
    crashed_once,
    decide_handshake_verdict,
    decide_l29_older_build_verdict,
    decide_l29_verdict,
    decide_l31_verdict,
    decide_l32_migrating_verdict,
    decide_l32_wait_verdict,
    decide_l33_exit_79_verdict,
    decide_l33_owner_gone_wait_verdict,
    decide_l34_verdict,
    decide_l35_subcase,
    describe_command_end,
    drain_loss_exit,
    open_hold_step,
    sends_summary,
)
from faults.tier1.harness.report import Verdict

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SRC = REPO_ROOT / 'core' / 'src'


def _task(task_id: str = 't1', **changes: object) -> TaskEnd:
    base = TaskEnd(
        task_id=task_id,
        found=True,
        status='COMPLETED',
        error_code=None,
        attempts=1,
        first_started_at=100.0,
        result_value='rl_ok:a',
        expected_value='rl_ok:a',
        claimed_at=99.5,
        worker_id='w-new',
    )
    return replace(base, **changes)  # type: ignore[arg-type]


def _send(label: str, started: float, ended: float, outcome: SendOutcome, task_id: str | None) -> SendRecord:
    return SendRecord(label=label, task_id=task_id, outcome=outcome, code=None, started_at=started, ended_at=ended)


# ---- Sends and tasks ----


def test_send_windows_cover_each_boundary() -> None:
    kwargs = {'requested_at': 10.0, 'drain_end_at': 20.0, 'post_drain_observed_at': 21.0}
    assert classify_send_window(_send('a', 1.0, 2.0, SendOutcome.APPLIED, 'a'), **kwargs) is SendWindow.BEFORE_REQUEST
    assert classify_send_window(_send('b', 11.0, 12.0, SendOutcome.APPLIED, 'b'), **kwargs) is SendWindow.DRAIN
    assert (
        classify_send_window(_send('c', 22.0, 22.5, SendOutcome.REFUSED_ADVANCED, 'c'), **kwargs)
        is SendWindow.AFTER_MIGRATING
    )
    assert classify_send_window(_send('d', 19.9, 20.5, SendOutcome.APPLIED, 'd'), **kwargs) is SendWindow.STRADDLING
    assert classify_send_window(_send('e', 9.9, 10.5, SendOutcome.APPLIED, 'e'), **kwargs) is SendWindow.STRADDLING


def test_task_end_predicates() -> None:
    assert completed_once(_task())
    assert not completed_once(_task(attempts=2))
    assert not completed_once(_task(result_value='other'))
    assert not completed_once(_task(found=False))
    assert completed_once_by(_task(), 'w-new')
    assert not completed_once_by(_task(), 'w-old')
    assert crashed_once(_task(status='FAILED', error_code='WORKER_CRASHED', result_value=None))
    assert not crashed_once(_task(status='FAILED', error_code='TIMEOUT'))


def test_sends_summary_counts_every_outcome() -> None:
    sends = [
        _send('a', 1, 2, SendOutcome.APPLIED, 'a'),
        _send('b', 1, 2, SendOutcome.REFUSED_ADVANCED, 'b'),
    ]
    assert sends_summary(sends) == {'APPLIED': 1, 'REFUSED_ADVANCED': 1, 'REFUSED_OTHER': 0}


# ---- Helpers ----


def test_upgrade_report_is_the_last_report_line() -> None:
    text = (
        'INFO waiting\n'
        'horsies upgrade: ADVANCE_IN_PROGRESS: another run holds it\n'
        'horsies upgrade: WORKERS_WITHOUT_RELEASE_LINE: workers w-1 (host-a) run a build\n'
        'INFO worker w-2 is named in a log line only\n'
    )
    assert parse_upgrade_report(text) == UpgradeReport(
        outcome='WORKERS_WITHOUT_RELEASE_LINE',
        text='workers w-1 (host-a) run a build',
    )
    assert parse_upgrade_outcome(text) == 'WORKERS_WITHOUT_RELEASE_LINE'
    assert parse_upgrade_report('no report here') is None
    assert parse_upgrade_outcome('horsies upgrade: lowercase: x') is None


def test_worker_start_cause_is_the_last_documented_line() -> None:
    text = (
        '[03:23:49] [worker]      [INFO]    worker child processes ready: 4/4\n'
        '[03:23:50] [worker]      [ERROR]   Worker start failed (SCHEMA_REFUSED): database schema version '
        '1026 is newer than this build supports (1025)\n'
    )
    assert parse_worker_start_cause(text) == 'SCHEMA_REFUSED'
    assert parse_worker_start_cause('Worker start failed (RELEASE_LINE_NOT_YET_ADVANCED): x') == (
        'RELEASE_LINE_NOT_YET_ADVANCED'
    )
    assert parse_worker_start_cause('Worker failed (LIVENESS_LOST): x') is None
    assert parse_worker_start_cause('exit 1') is None


def test_database_url_replaces_the_database_and_the_application_name() -> None:
    url = database_url(
        'postgresql://horsies:horsies@postgres:5432/horsies_faults?application_name=x&connect_timeout=1',
        database='fault_rl_l14_abc',
        application_name='rl_l14_m1',
    )
    assert url.startswith('postgresql://horsies:horsies@postgres:5432/fault_rl_l14_abc?')
    assert 'application_name=rl_l14_m1' in url
    assert 'connect_timeout=1' in url
    assert url.count('application_name=') == 1


def test_row_database_name_is_bounded_and_cleaned() -> None:
    name = row_database_name('rl-L14', 'Run.42')
    assert name == 'fault_rl_rl_l14_run_42'
    assert len(row_database_name('x' * 100, 'y')) == 63


def test_build_venvs() -> None:
    assert build_venv(LineBuild.UNDER_TEST) == Path('/opt/venv')
    assert build_venv(LineBuild.NEXT_LINE) == Path('/opt/release-line/next-line')
    assert build_venv(LineBuild.BEFORE_LINE_0_8_2) == Path('/opt/release-line/v0-8-2')


def test_verify_messages_round_trip() -> None:
    request = VerifyRequest(db_url='u', profile_name='fast', task_ids=('a',), task_name='n', wait_terminal_s=5.0)
    assert VerifyRequest.from_json(request.to_json()) == request
    report = VerifyReport(
        invariant_violations=('v',),
        tasks=(VerifiedTask('a', True, 'COMPLETED', None, 1, 1.5, 2.5, 'rl_ok:x', 1.25, 'w-1'),),
        listed_task_ids=('a',),
        error=None,
    )
    assert VerifyReport.from_json(report.to_json()) == report


def test_verifier_writes_operational_errors_and_exits_on_its_own_defects(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faults.tier1.harness import release_line_verify as verify

    request_path = tmp_path / 'request.json'
    report_path = tmp_path / 'report.json'
    request_path.write_text(
        VerifyRequest(db_url='u', profile_name='fast', task_ids=(), task_name='n', wait_terminal_s=1.0).to_json(),
        encoding='utf-8',
    )

    async def _operational(_request: VerifyRequest) -> VerifyReport:
        raise psycopg.OperationalError('connection refused')

    monkeypatch.setattr(verify, '_verify', _operational)
    assert verify.main(['verify', str(request_path), str(report_path)]) == 1
    written = VerifyReport.from_json(report_path.read_text(encoding='utf-8'))
    assert written.error is not None and written.error.startswith('OperationalError')

    async def _defect(_request: VerifyRequest) -> VerifyReport:
        raise KeyError('status')

    report_path.unlink()
    monkeypatch.setattr(verify, '_verify', _defect)
    assert verify.main(['verify', str(request_path), str(report_path)]) == VERIFIER_DEFECT_EXIT_CODE
    assert not report_path.exists()


def test_superseded_and_boot_refused_exit_expectations() -> None:
    assert check_worker_exits(
        [
            WorkerExitObservation('w', 82, ExitExpectation.SUPERSEDED),
            WorkerExitObservation('n', 1, ExitExpectation.BOOT_REFUSED),
        ],
    ) == []
    violations = check_worker_exits(
        [
            WorkerExitObservation('w', 0, ExitExpectation.SUPERSEDED),
            WorkerExitObservation('n', 82, ExitExpectation.BOOT_REFUSED),
        ],
    )
    assert len(violations) == 2


def test_identity_rules_of_each_build() -> None:
    from faults.tier1.tests.release_line_support import BuildIdentity, identity_mismatch

    base = BuildIdentity(line=2, migrations=(1000, 1025), task_constraints=frozenset(), task_columns=frozenset({'id'}))
    ok_next = replace(base, line=3)
    assert identity_mismatch(LineBuild.NEXT_LINE, under_test=base, found=ok_next) is None
    assert identity_mismatch(LineBuild.NEXT_LINE, under_test=base, found=base) is not None
    exclusive = replace(
        base, line=3, migrations=(1000, 1025, 1026),
        task_constraints=frozenset({'horsies_fault_harness_exclusive'}),
    )
    assert identity_mismatch(LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION, under_test=base, found=exclusive) is None
    assert identity_mismatch(LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION, under_test=base, found=ok_next) is not None
    online = replace(
        base, migrations=(1000, 1025, 1026), task_columns=frozenset({'id', 'horsies_fault_harness_note'}),
    )
    assert identity_mismatch(LineBuild.SAME_LINE_ONLINE_MIGRATION, under_test=base, found=online) is None
    no_column = replace(online, task_columns=frozenset({'id'}))
    assert identity_mismatch(LineBuild.SAME_LINE_ONLINE_MIGRATION, under_test=base, found=no_column) is not None
    assert identity_mismatch(LineBuild.SAME_LINE_ONLINE_MIGRATION, under_test=base, found=exclusive) is not None


def test_line_timeline_records_each_stage_once() -> None:
    from faults.tier1.tests.release_line_support import LineTimeline, stored_state

    timeline = LineTimeline()
    timeline.observe(StoredLine('SETTLED', 2, None, 1.0, None, None, None, 5.0), older_line=2)
    assert timeline.requested_at is None
    timeline.observe(StoredLine('ADVANCE_REQUESTED', 2, 3, 1.0, 6.0, None, None, 6.5), older_line=2)
    timeline.observe(StoredLine('ADVANCE_REQUESTED', 2, 3, 1.0, 6.0, None, 7.0, 7.5), older_line=2)
    timeline.observe(StoredLine('MIGRATING', 2, 3, 1.0, 6.0, 9.0, None, 9.5), older_line=2)
    timeline.observe(StoredLine('SETTLED', 3, None, 10.0, None, None, None, 10.5), older_line=2)
    assert (timeline.requested_at, timeline.requested_observed_at) == (6.0, 6.5)
    assert timeline.holder_free_seen_at == 7.0
    assert (timeline.migrating_at, timeline.migrating_observed_at) == (9.0, 9.5)
    assert (timeline.settled_line, timeline.settled_observed_at) == (3, 10.5)
    assert timeline.last_requested_observed_at == 7.5
    assert (timeline.drain_end_at, timeline.post_drain_observed_at) == (9.0, 9.5)
    no_migrating_read = LineTimeline()
    no_migrating_read.observe(StoredLine('ADVANCE_REQUESTED', 2, 3, 1.0, 6.0, None, None, 6.5), older_line=2)
    no_migrating_read.observe(StoredLine('SETTLED', 3, None, 10.0, None, None, None, 10.5), older_line=2)
    assert (no_migrating_read.drain_end_at, no_migrating_read.post_drain_observed_at) == (6.5, 10.5)
    assert stored_state(LineTableAbsent(1.0)) == ('NO_TABLE', None, None)
    assert stored_state(LineRowAbsent(1.0)) == ('NO_ROW', None, None)
    assert stored_state(None) == ('NOT_READ', None, None)


def test_install_hold_admits_only_the_command_at_migrating() -> None:
    from faults.tier1.tests.release_line_support import InstallHold, command_session_names

    assert command_session_names('rl_l14_up') == ('rl_l14_up', 'rl_l14_up_session', 'rl_l14_up_direct')
    migrating = StoredLine('MIGRATING', 2, 3, 1.0, 6.0, 9.0, None, 9.5)
    requested = StoredLine('ADVANCE_REQUESTED', 2, 3, 1.0, 6.0, None, None, 6.5)

    clean = InstallHold(command_label='rl_l14_up')
    clean.check((), requested)
    clean.check(('rl_l14_up_session',), migrating)
    assert clean.violation is None
    assert clean.tries_seen == {'rl_l14_up_session'}

    early = InstallHold(command_label='rl_l14_up')
    early.check(('rl_l14_up',), requested)
    assert early.violation == 'the command tried the install lock before MIGRATING was read'

    other = InstallHold(command_label='rl_l32b_up1')
    other.check(('rl_l32b_b1_session',), migrating)
    assert other.violation is not None and 'rl_l32b_b1_session' in other.violation
    other.check(('rl_l32b_up1',), requested)
    assert 'rl_l32b_b1_session' in (other.violation or ''), 'the first violation is kept'


def test_refusal_allowance_is_one_connect_one_statement_and_the_process_end() -> None:
    from faults.tier1.app.config import load_profile_timing
    from faults.tier1.tests.release_line_support import PROCESS_END_ALLOWANCE_S, refusal_allowance_s

    timing = load_profile_timing('fast')
    assert refusal_allowance_s(timing, caller_work_bound_s=30.0) == (
        timing.effective_connect_timeout_s + 30.0 + PROCESS_END_ALLOWANCE_S
    )


# ---- Mirrored product constants ----


def test_release_line_constants_pinned_to_core() -> None:
    from faults.tier1.tests import release_line_support as support

    migrations_rs = (CORE_SRC / 'broker' / 'migrations.rs').read_text(encoding='utf-8')
    assert f'const INSTALL_LOCK_NAME: &str = "{support.INSTALL_LOCK_NAME}";' in migrations_rs
    assert (
        f'pub const INSTALL_LOCK_WAIT: Duration = Duration::from_secs({int(support.INSTALL_LOCK_WAIT_S)});'
        in migrations_rs
    )
    poll_ms = round(support.INSTALL_LOCK_POLL_S * 1_000)
    assert f'const INSTALL_LOCK_POLL: Duration = Duration::from_millis({poll_ms});' in migrations_rs
    assert f'"{support.INSTALL_LOCK_TRY_SQL}",' in migrations_rs
    assert migrations_rs.count('pg_try_advisory_lock($1) AS acquired') == 1
    assert f'ADD CONSTRAINT {support.FAULT_EXCLUSIVE_CONSTRAINT} CHECK (id IS NOT NULL);' in migrations_rs
    assert f'"ALTER TABLE horsies_tasks ADD COLUMN {support.FAULT_ONLINE_COLUMN} text;\\n"' in migrations_rs
    boot_rs = (CORE_SRC / 'broker' / 'release_line' / 'boot.rs').read_text(encoding='utf-8')
    assert (
        'pub(crate) const ADVANCE_ABANDONMENT_GRACE: Duration = '
        f'Duration::from_secs({int(support.ADVANCE_ABANDONMENT_GRACE_S)});' in boot_rs
    )
    broker_rs = (CORE_SRC / 'core' / 'config' / 'broker.rs').read_text(encoding='utf-8')
    assert f'fn default_pool_timeout_seconds() -> u32 {{\n    {int(support.CALLER_WORK_BOUND_S)}\n}}' in broker_rs
    watch_rs = (CORE_SRC / 'worker' / 'liveness' / 'line_watch.rs').read_text(encoding='utf-8')
    assert 'pub const RELEASE_LINE_SUPERSEDED_EXIT_CODE: i32 = 82;' in watch_rs
    variants_rs = (CORE_SRC / 'fault_harness_build.rs').read_text(encoding='utf-8')
    for build in (
        LineBuild.NEXT_LINE,
        LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION,
        LineBuild.SAME_LINE_ONLINE_MIGRATION,
    ):
        assert f'b"{build.value}"' in variants_rs
    assert '#[cfg(horsies_fault_harness)]' in variants_rs


def test_install_lock_key_is_the_digest_of_the_name() -> None:
    from faults.tier1.tests.release_line_support import install_lock_key

    digest = hashlib.sha256(b'horsies:schema:v1').digest()
    assert install_lock_key() == int.from_bytes(digest[:8], 'big', signed=True)


# ---- L34 ----


def _l34(**changes: object) -> L34Observation:
    base = L34Observation(
        setup_error=None,
        post_fault_error=None,
        older_line=2,
        newer_line=3,
        older_lock_held_at_start=True,
        line_settled_at_older_before=True,
        control_start_to_lock_s=1.5,
        refusal_allowance_s=36.0,
        newer_exit_code=1,
        newer_runtime_s=1.7,
        newer_cause='RELEASE_LINE_NOT_YET_ADVANCED',
        newer_took_lock=False,
        line_unchanged_after=True,
        older_running_after=True,
        tasks_after_sent=3,
        tasks=(_task(),),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'older_lock_held_at_start': False}, Verdict.INCONCLUSIVE),
        ({'line_settled_at_older_before': False}, Verdict.INCONCLUSIVE),
        ({'control_start_to_lock_s': None}, Verdict.INCONCLUSIVE),
        ({'tasks_after_sent': 0}, Verdict.INCONCLUSIVE),
        ({'newer_exit_code': None}, Verdict.RED),
        ({'newer_exit_code': 82}, Verdict.RED),
        ({'newer_cause': 'SCHEMA_REFUSED'}, Verdict.RED),
        ({'newer_cause': None}, Verdict.RED),
        ({'newer_runtime_s': 45.0}, Verdict.RED),
        ({'newer_took_lock': True}, Verdict.RED),
        ({'line_unchanged_after': False}, Verdict.RED),
        ({'older_running_after': False}, Verdict.RED),
        ({'tasks': (_task(attempts=2),)}, Verdict.RED),
    ],
)
def test_l34_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    decision = decide_l34_verdict(_l34(**changes))
    assert decision.verdict is verdict
    assert (decision.fault_proof is not None) == (verdict in {Verdict.GREEN, Verdict.RED})


def test_l34_bound_is_the_control_plus_the_allowance() -> None:
    assert decide_l34_verdict(_l34(newer_runtime_s=37.5)).verdict is Verdict.GREEN
    assert decide_l34_verdict(_l34(newer_runtime_s=37.6)).verdict is Verdict.RED


# ---- L14 / L30 ----


def _handshake(**changes: object) -> HandshakeObservation:
    sends = (
        _send('drain', 11.0, 12.0, SendOutcome.APPLIED, 'd1'),
        _send('late', 13.0, 14.0, SendOutcome.APPLIED, 'd2'),
        *(_send(f'a{i}', 22.0 + i, 22.5 + i, SendOutcome.REFUSED_ADVANCED, f'r{i}') for i in range(3)),
    )
    base = HandshakeObservation(
        setup_error=None,
        post_fault_error=None,
        install_hold_violation=None,
        producer_error=None,
        expects_migration=True,
        older_worker_ids=('w-old-1', 'w-old-2'),
        older_held_at_request=2,
        requested_at=10.0,
        migrating_at=20.0,
        drain_end_at=20.0,
        post_drain_observed_at=21.0,
        last_older_lock_held_at=18.0,
        first_all_free_at=18.5,
        first_no_older_backend_at=19.0,
        older_exit_codes=(82, 82),
        older_rows_left=0,
        upgrade_exit_code=0,
        upgrade_outcome='SETTLED',
        expected_new_line=3,
        settled_line_after=3,
        migrations_before=(1000, 1025),
        migrations_after=(1000, 1025, 1026),
        fault_migration_version=1026,
        fault_constraint_present=True,
        sends=sends,
        tasks=(
            _task('d1', first_started_at=11.5, claimed_at=11.2, worker_id='w-old-1'),
            _task('d2', first_started_at=40.0, claimed_at=39.8, worker_id='w-new'),
        ),
        listed_task_ids=('d1', 'd2'),
        newer_worker_started_at=30.0,
        probe_interval_s=5.0,
        stop_claim_allowance_s=1.0,
        min_after_migrating_sends=3,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        (
            {'expects_migration': False, 'migrations_after': (1000, 1025), 'fault_constraint_present': False},
            Verdict.GREEN,
        ),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'install_hold_violation': "'x' waited on the install lock"}, Verdict.INCONCLUSIVE),
        ({'post_drain_observed_at': None}, Verdict.INCONCLUSIVE),
        ({'drain_end_at': None}, Verdict.INCONCLUSIVE),
        ({'older_held_at_request': 1}, Verdict.INCONCLUSIVE),
        ({'sends': ()}, Verdict.INCONCLUSIVE),
        ({'min_after_migrating_sends': 9}, Verdict.INCONCLUSIVE),
        ({'newer_worker_started_at': None}, Verdict.INCONCLUSIVE),
        (
            {
                'tasks': (
                    _task('d1', first_started_at=11.5, claimed_at=11.2, worker_id='w-old-1'),
                    _task('d2', first_started_at=15.0, claimed_at=14.8, worker_id='w-old-2'),
                ),
            },
            Verdict.INCONCLUSIVE,
        ),
        ({'producer_error': 'TypeError: boom'}, Verdict.RED),
        ({'older_exit_codes': (82, 1)}, Verdict.RED),
        ({'older_rows_left': 1}, Verdict.RED),
        ({'upgrade_outcome': 'OLDER_LINE_WORKERS_LIVE'}, Verdict.RED),
        ({'settled_line_after': 2}, Verdict.RED),
        ({'migrations_after': (1000, 1025)}, Verdict.RED),
        ({'fault_constraint_present': False}, Verdict.RED),
        ({'listed_task_ids': ('d1', 'd2', 'r0')}, Verdict.RED),
        (
            {
                'tasks': (
                    _task('d1', first_started_at=11.5, claimed_at=11.2, worker_id='w-old-1'),
                    _task('d2', first_started_at=40.0, attempts=2),
                ),
            },
            Verdict.RED,
        ),
        ({'first_no_older_backend_at': None}, Verdict.INCONCLUSIVE),
        ({'first_no_older_backend_at': 19.99}, Verdict.INCONCLUSIVE),
        (
            {
                'tasks': (
                    _task('d1', first_started_at=11.5, claimed_at=None, worker_id='w-old-1'),
                    _task('d2', first_started_at=40.0),
                ),
            },
            Verdict.INCONCLUSIVE,
        ),
    ],
)
def test_handshake_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_handshake_verdict(_handshake(**changes)).verdict is verdict


def test_handshake_refused_drain_send_and_applied_late_send_are_red() -> None:
    refused_drain = (
        _send('drain', 11.0, 12.0, SendOutcome.REFUSED_OTHER, 'd1'),
        *(_send(f'a{i}', 22.0 + i, 22.5 + i, SendOutcome.REFUSED_ADVANCED, f'r{i}') for i in range(3)),
    )
    assert decide_handshake_verdict(_handshake(sends=refused_drain)).verdict is Verdict.RED
    applied_late = (
        _send('drain', 11.0, 12.0, SendOutcome.APPLIED, 'd1'),
        _send('late', 22.0, 22.5, SendOutcome.APPLIED, 'x'),
        *(_send(f'a{i}', 23.0 + i, 23.5 + i, SendOutcome.REFUSED_ADVANCED, f'r{i}') for i in range(3)),
    )
    assert decide_handshake_verdict(_handshake(sends=applied_late)).verdict is Verdict.RED


def test_handshake_lock_proof_needs_a_free_sample_before_migrating() -> None:
    # No MIGRATING read: the last read with the request at 20.00 bounds MIGRATING from below;
    # a lock seen held at 20.05 (released at 20.06, the command settles at 20.08) is not held
    # after MIGRATING, and no sample saw every lock free before it: INCONCLUSIVE, never RED.
    no_fault = _handshake(
        migrating_at=None,
        drain_end_at=20.0,
        post_drain_observed_at=21.0,
        last_older_lock_held_at=20.05,
        first_all_free_at=None,
        first_no_older_backend_at=19.0,
    )
    decision = decide_handshake_verdict(no_fault)
    assert decision.verdict is Verdict.INCONCLUSIVE
    assert decision.reason == 'no sample with every older lock free before MIGRATING'
    # A free sample before the lower bound of MIGRATING (after the last held one) proves it.
    proven = replace(no_fault, last_older_lock_held_at=19.0, first_all_free_at=19.5)
    assert decide_handshake_verdict(proven).verdict is Verdict.GREEN
    # A free sample after the lower bound does not.
    late_free = replace(no_fault, last_older_lock_held_at=19.9, first_all_free_at=20.0)
    assert decide_handshake_verdict(late_free).verdict is Verdict.INCONCLUSIVE


def test_handshake_lock_held_after_migrating_is_red() -> None:
    # MIGRATING read: a lock seen held at or after its stored write.
    assert decide_handshake_verdict(_handshake(last_older_lock_held_at=20.0)).verdict is Verdict.RED
    # No MIGRATING read: a lock seen held at or after the first read of the new line.
    no_read = _handshake(migrating_at=None, drain_end_at=20.0, post_drain_observed_at=21.0)
    assert decide_handshake_verdict(replace(no_read, last_older_lock_held_at=21.0)).verdict is Verdict.RED
    assert decide_handshake_verdict(no_read).verdict is Verdict.GREEN
    # A lock seen held after a sample with every older lock free: taken again after the request.
    again = decide_handshake_verdict(replace(no_read, last_older_lock_held_at=19.5))
    assert again.verdict is Verdict.RED
    assert again.reason == 'an older lock was held again after every older lock was free'


def test_handshake_product_failures_that_remove_a_stage_are_red() -> None:
    # The older workers never drain: the command ends OLDER_LINE_WORKERS_LIVE, no MIGRATING,
    # the harness stop gives exits 0 and two rows stay.
    never_drained = _handshake(
        migrating_at=None,
        drain_end_at=None,
        post_drain_observed_at=None,
        upgrade_exit_code=1,
        upgrade_outcome='OLDER_LINE_WORKERS_LIVE',
        older_exit_codes=(0, 0),
        older_rows_left=2,
        settled_line_after=None,
        migrations_after=(1000, 1025),
        tasks=(),
        listed_task_ids=(),
        newer_worker_started_at=None,
    )
    decision = decide_handshake_verdict(never_drained)
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'horsies upgrade did not return SETTLED'
    assert decision.fault_proof is not None
    # A send after MIGRATING raises: the producer stops; too few sends after MIGRATING.
    raised = _handshake(
        producer_error='ValueError: payload',
        sends=(_send('drain', 11.0, 12.0, SendOutcome.APPLIED, 'd1'),),
    )
    decision = decide_handshake_verdict(raised)
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'an older-line send raised: ValueError: payload'


def test_handshake_older_claims_past_the_probe_are_red() -> None:
    # Bound: requested_at 10 + P_probe 5 + allowance 1 = 16.
    within = _task('d1', first_started_at=16.5, claimed_at=16.0, worker_id='w-old-1')
    late = _task('d1', first_started_at=16.5, claimed_at=16.1, worker_id='w-old-1')
    newer = _task('d2', first_started_at=40.0, claimed_at=39.8, worker_id='w-new')
    assert decide_handshake_verdict(_handshake(tasks=(within, newer))).verdict is Verdict.GREEN
    decision = decide_handshake_verdict(_handshake(tasks=(late, newer)))
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'an older worker claimed a task past P_probe after the request'
    # A late claim by a worker of the new line is not an older claim.
    assert decide_handshake_verdict(
        _handshake(tasks=(replace(late, worker_id='w-new'), newer)),
    ).verdict is Verdict.GREEN


# ---- L35 ----


def _shared(**changes: object) -> L35SharedObservation:
    base = L35SharedObservation(
        setup_error=None,
        post_fault_error=None,
        install_hold_violation=None,
        requested_at=10.0,
        migrating_at=20.0,
        migrating_observed_at=21.0,
        upgrade_settled=True,
        command_end=CommandExited(returncode=0, outcome='SETTLED'),
        unexpected_listed_task_ids=(),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


def _sub(kind: L35Kind, **changes: object) -> L35SubcaseObservation:
    drain = kind in {L35Kind.DRAIN_READ_COMMITTED, L35Kind.DRAIN_OPEN_ACROSS_MIGRATING}
    base = L35SubcaseObservation(
        kind=kind,
        error=None,
        ran=True,
        send_started_at=11.0 if drain else 22.0,
        send_ended_at=11.5 if drain else 22.5,
        snapshot_at=15.0 if kind is L35Kind.MIGRATING_REPEATABLE_READ else None,
        answer=SendInAnswer.QUEUED if drain else SendInAnswer.LINE_ADVANCED,
        answer_code=None,
        fence_answered=not drain,
        committed_after=True,
        commit_started_at=19.5 if kind is L35Kind.DRAIN_OPEN_ACROSS_MIGRATING else 11.6,
        hold_end=OpenHoldEnd.WAITER_SEEN if kind is L35Kind.DRAIN_OPEN_ACROSS_MIGRATING else OpenHoldEnd.NOT_HELD,
        task_completed_once=drain,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('kind', 'shared', 'sub', 'verdict'),
    [
        (L35Kind.DRAIN_READ_COMMITTED, {}, {}, Verdict.GREEN),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {}, Verdict.GREEN),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {}, Verdict.GREEN),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {}, Verdict.GREEN),
        (L35Kind.DRAIN_READ_COMMITTED, {'setup_error': 'x'}, {}, Verdict.SETUP_FAILED),
        (L35Kind.DRAIN_READ_COMMITTED, {'post_fault_error': 'x'}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {'install_hold_violation': 'x'}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'error': 'OperationalError: x'}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {'migrating_observed_at': None}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {'migrating_at': None}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {'requested_at': None}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {'ran': False}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {'upgrade_settled': False}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'send_ended_at': 20.5}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'answer': SendInAnswer.LINE_ADVANCED}, Verdict.RED),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'task_completed_once': False}, Verdict.RED),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'send_ended_at': 20.5}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'answer': SendInAnswer.OTHER}, Verdict.RED),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'committed_after': False}, Verdict.RED),
        # migrating_at (20.0) is the start of the statement that waited for the commit: a commit
        # after it is the expected order; a commit after the first read of MIGRATING (21.0) is not.
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'commit_started_at': 20.5}, Verdict.GREEN),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'commit_started_at': 21.5}, Verdict.RED),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'hold_end': OpenHoldEnd.COMMAND_ENDED}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'hold_end': OpenHoldEnd.DEADLINE}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'hold_end': OpenHoldEnd.NOT_HELD}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, {}, {'task_completed_once': False}, Verdict.RED),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {'send_started_at': 20.5}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {'snapshot_at': 20.5}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {'snapshot_at': None}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {'answer': SendInAnswer.QUEUED}, Verdict.RED),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {'fence_answered': False}, Verdict.RED),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {'committed_after': False}, Verdict.RED),
        (L35Kind.MIGRATING_READ_COMMITTED, {'unexpected_listed_task_ids': ('x',)}, {}, Verdict.RED),
    ],
)
def test_l35_verdict_paths(
    kind: L35Kind,
    shared: dict[str, object],
    sub: dict[str, object],
    verdict: Verdict,
) -> None:
    assert decide_l35_subcase(_shared(**shared), _sub(kind, **sub)).verdict is verdict


def test_l35_migrating_not_read_names_the_command_end() -> None:
    # The command's MIGRATING write met its lock wait behind a drain transaction that the row
    # kept open, and the command then ended DATABASE_UNAVAILABLE: no sub-case saw MIGRATING, and
    # the two sends after MIGRATING never ran.
    shared = _shared(
        migrating_at=None,
        migrating_observed_at=None,
        upgrade_settled=False,
        command_end=CommandExited(returncode=1, outcome='DATABASE_UNAVAILABLE'),
    )
    for kind in L35Kind:
        sub = _sub(kind)
        if kind in {L35Kind.MIGRATING_READ_COMMITTED, L35Kind.MIGRATING_REPEATABLE_READ}:
            sub = _sub(kind, ran=False, send_started_at=None, send_ended_at=None, answer=None)
        decision = decide_l35_subcase(shared, sub)
        assert decision.verdict is Verdict.INCONCLUSIVE
        assert decision.reason == 'MIGRATING was not read; the command exited 1 with DATABASE_UNAVAILABLE'


def test_l35_reasons_name_the_missing_observation() -> None:
    no_request = decide_l35_subcase(
        _shared(requested_at=None, command_end=CommandRunning()), _sub(L35Kind.DRAIN_READ_COMMITTED),
    )
    assert no_request.reason == 'the advance request was not read; the command still running'
    not_run = decide_l35_subcase(_shared(), _sub(L35Kind.MIGRATING_READ_COMMITTED, ran=False))
    assert not_run.reason == 'the send of migrating-read-committed did not run'
    not_waited = decide_l35_subcase(
        _shared(), _sub(L35Kind.DRAIN_OPEN_ACROSS_MIGRATING, hold_end=OpenHoldEnd.COMMAND_ENDED),
    )
    assert not_waited.reason == (
        'the MIGRATING write was not seen waiting for the open transaction (hold ended: command-ended)'
    )


def test_describe_command_end_of_each_end() -> None:
    assert describe_command_end(CommandExited(returncode=0, outcome='SETTLED')) == 'exited 0 with SETTLED'
    assert describe_command_end(CommandExited(returncode=1, outcome=None)) == 'exited 1 with no report line'
    assert describe_command_end(CommandRunning()) == 'still running'
    assert describe_command_end(CommandNotStarted()) == 'not started'


@pytest.mark.parametrize(
    ('waiters', 'command_running', 'now', 'step'),
    [
        # A waiter ends the hold first: the transaction must commit before the command's lock
        # wait does, even when the command ended or the deadline passed in the same poll.
        (1, True, 5.0, OpenHoldEnd.WAITER_SEEN),
        (1, False, 15.0, OpenHoldEnd.WAITER_SEEN),
        (0, False, 5.0, OpenHoldEnd.COMMAND_ENDED),
        (0, False, 15.0, OpenHoldEnd.COMMAND_ENDED),
        (0, True, 10.0, OpenHoldEnd.DEADLINE),
        (0, True, 15.0, OpenHoldEnd.DEADLINE),
        (0, True, 9.9, KeepHolding()),
    ],
)
def test_open_hold_step_of_each_poll(
    waiters: int,
    command_running: bool,
    now: float,
    step: OpenHoldEnd | KeepHolding,
) -> None:
    assert open_hold_step(waiters=waiters, command_running=command_running, now=now, deadline=10.0) == step


def test_install_hold_before_migrating_admits_no_try() -> None:
    from faults.tier1.tests.release_line_support import InstallHold

    clean = InstallHold(command_label='rl_l35_up')
    clean.check_before_migrating(())
    assert clean.violation is None

    command = InstallHold(command_label='rl_l35_up')
    command.check_before_migrating(('rl_l35_up_session',))
    assert command.violation == 'the command tried the install lock before MIGRATING was read'

    other = InstallHold(command_label='rl_l35_up')
    other.check_before_migrating(('rl_l35_n1_session',))
    assert other.violation == "'rl_l35_n1_session' tried the install lock that the harness held"
    assert other.tries_seen == {'rl_l35_n1_session'}


def _newest_function_definition(function: str) -> str:
    """The text of the newest migration's definition of ``function``, up to
    the end of its body."""
    marker = f'FUNCTION {function}('
    definitions: list[str] = []
    for path in sorted((REPO_ROOT / 'core' / 'migrations').glob('*.sql')):
        text = path.read_text(encoding='utf-8')
        start = text.rfind(marker)
        if start >= 0:
            definitions.append(text[start : text.index('$$;', start)])
    assert definitions, f'no migration defines {function}'
    return definitions[-1]


def test_l35_hold_premise_pinned_to_core() -> None:
    # The hold sees the MIGRATING write as a relation lock waiter on horsies_release_line, and
    # its open transaction is what that write waits for: the fence holds ACCESS SHARE, the
    # MIGRATING step asks for ACCESS EXCLUSIVE first, with lock_timeout = the caller work bound.
    fence = _newest_function_definition('horsies_release_line_fence')
    assert 'LOCK TABLE horsies_release_line IN ACCESS SHARE MODE;' in fence
    begin = _newest_function_definition('horsies_begin_line_migration')
    lock = begin.index('LOCK TABLE horsies_release_line IN ACCESS EXCLUSIVE MODE;')
    assert 'horsies_release_line r' not in begin[:lock], 'the lock comes before every read of the line'
    upgrade_rs = (CORE_SRC / 'broker' / 'release_line' / 'upgrade' / 'database.rs').read_text(encoding='utf-8')
    assert (
        '        let caller_work_bound = self.pool.caller_work_bound();\n'
        '        let lock_wait = exclusive_lock_wait(caller_work_bound);\n'
    ) in upgrade_rs
    assert '        let setting = lock_wait.setting();\n' in upgrade_rs
    assert '&SET_LOCAL_LOCK_TIMEOUT.bind().value(&setting).finish(),' in upgrade_rs
    migrations_rs = (CORE_SRC / 'broker' / 'migrations.rs').read_text(encoding='utf-8')
    assert (
        'pub(crate) fn exclusive_lock_wait(caller_work_bound: Duration) -> MigrationLockWait {\n'
        '    MigrationLockWait::within_bounds(caller_work_bound)\n}'
    ) in migrations_rs


def test_l35_an_error_of_one_subcase_leaves_its_siblings() -> None:
    shared = _shared()
    failed = _sub(L35Kind.MIGRATING_READ_COMMITTED, error='OperationalError: reset')
    assert decide_l35_subcase(shared, failed).verdict is Verdict.INCONCLUSIVE
    for kind in (L35Kind.DRAIN_READ_COMMITTED, L35Kind.MIGRATING_REPEATABLE_READ):
        assert decide_l35_subcase(shared, _sub(kind)).verdict is Verdict.GREEN


# ---- L32 ----


def _l32_wait(**changes: object) -> L32WaitObservation:
    base = L32WaitObservation(
        setup_error=None,
        post_fault_error=None,
        killed_during_wait=True,
        holder_gone_after_kill=True,
        draining_worker_exit=82,
        holder_free_seen_at=100.0,
        grace_s=600.0,
        boot1_exit=82,
        boot1_took_lock=False,
        boot2_exit=82,
        boot2_exited_at=650.0,
        boot2_took_lock=False,
        boot3_started_at=710.0,
        boot3_took_lock=True,
        boot3_exit_before_stop=None,
        withdrawn_to_older_line=True,
        task_after_completed=True,
        migrations_unchanged=True,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'killed_during_wait': False}, Verdict.INCONCLUSIVE),
        ({'holder_gone_after_kill': False}, Verdict.INCONCLUSIVE),
        ({'boot2_exited_at': 700.5}, Verdict.INCONCLUSIVE),
        ({'boot3_started_at': 699.0}, Verdict.INCONCLUSIVE),
        ({'boot1_exit': 0}, Verdict.RED),
        ({'boot1_took_lock': True}, Verdict.RED),
        ({'holder_free_seen_at': None}, Verdict.RED),
        ({'boot2_exit': 0}, Verdict.RED),
        ({'boot3_took_lock': False}, Verdict.RED),
        ({'withdrawn_to_older_line': False}, Verdict.RED),
        ({'task_after_completed': False}, Verdict.RED),
        ({'migrations_unchanged': False}, Verdict.RED),
    ],
)
def test_l32_wait_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l32_wait_verdict(_l32_wait(**changes)).verdict is verdict


def _l32_migrating(**changes: object) -> L32MigratingObservation:
    base = L32MigratingObservation(
        setup_error=None,
        post_fault_error=None,
        install_hold_violation=None,
        migrating_observed_before_kill=True,
        killed_backends_gone=True,
        line_migrating_after_kill=True,
        older_boot_exit=82,
        older_boot_took_lock=False,
        rerun_exit=0,
        rerun_outcome='SETTLED',
        expected_new_line=3,
        settled_line_after=3,
        fault_migration_applied=True,
        tasks=(_task(),),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'install_hold_violation': "'rl_l32b_b1_session' waited"}, Verdict.INCONCLUSIVE),
        ({'migrating_observed_before_kill': False}, Verdict.INCONCLUSIVE),
        ({'killed_backends_gone': False}, Verdict.INCONCLUSIVE),
        ({'line_migrating_after_kill': False}, Verdict.RED),
        ({'older_boot_exit': 1}, Verdict.RED),
        ({'older_boot_took_lock': True}, Verdict.RED),
        ({'rerun_exit': 1}, Verdict.RED),
        ({'settled_line_after': None}, Verdict.RED),
        ({'fault_migration_applied': False}, Verdict.RED),
        ({'tasks': (_task(status='FAILED'),)}, Verdict.RED),
    ],
)
def test_l32_migrating_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l32_migrating_verdict(_l32_migrating(**changes)).verdict is verdict


# ---- L33 ----


def test_drain_loss_exit_by_profile() -> None:
    assert drain_loss_exit(drain_timeout_s=300, regain_bound_s=95, stop_allowance_s=30) is DrainLossExit.LIVENESS_LOST
    assert drain_loss_exit(drain_timeout_s=10, regain_bound_s=25, stop_allowance_s=30) is DrainLossExit.DRAIN_ENDS_FIRST


def _l33(**changes: object) -> L33Observation:
    base = L33Observation(
        setup_error=None,
        post_fault_error=None,
        install_hold_violation=None,
        killed_during_drain=True,
        draining_at_kill=True,
        kill_at=1000.0,
        regained_after_kill=False,
        expected_exit=DrainLossExit.LIVENESS_LOST,
        older_exit_code=79,
        older_exited_at=1093.0,
        regain_bound_s=95.0,
        probe_interval_s=5.0,
        exit_margin_s=3.0,
        recorded_regain_bound_ms=95_000,
        owner_gone_margin_s=15.0,
        observation_slack_s=40.0,
        migrating_at=1120.0,
        upgrade_settled=True,
        held_task=_task(status='FAILED', error_code='WORKER_CRASHED', result_value=None),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


_L33_GATES: list[tuple[dict[str, object], Verdict]] = [
    ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
    ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
    ({'install_hold_violation': 'x'}, Verdict.INCONCLUSIVE),
    ({'killed_during_drain': False}, Verdict.INCONCLUSIVE),
    ({'draining_at_kill': False}, Verdict.INCONCLUSIVE),
    ({'draining_at_kill': None}, Verdict.INCONCLUSIVE),
    ({'kill_at': None}, Verdict.INCONCLUSIVE),
    ({'recorded_regain_bound_ms': None}, Verdict.INCONCLUSIVE),
]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        *_L33_GATES,
        # The owner-gone wait holds on fast too: the drain timeout ends the drain with 82.
        ({'expected_exit': DrainLossExit.DRAIN_ENDS_FIRST, 'older_exit_code': 82}, Verdict.GREEN),
        ({'regained_after_kill': True}, Verdict.RED),
        ({'upgrade_settled': False}, Verdict.RED),
        ({'migrating_at': None}, Verdict.RED),
        ({'migrating_at': 1100.0}, Verdict.RED),
        ({'migrating_at': 1200.0}, Verdict.RED),
        ({'held_task': None}, Verdict.RED),
        ({'older_exit_code': 82}, Verdict.GREEN),
    ],
)
def test_l33_owner_gone_wait_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l33_owner_gone_wait_verdict(_l33(**changes)).verdict is verdict


_L33_GATE_REASONS: list[L33Gate] = [
    L33Gate.SETUP_FAILED,
    L33Gate.HARNESS_ERROR,
    L33Gate.INSTALL_LOCK_HOLD_VIOLATED,
    L33Gate.SESSION_NOT_KILLED_IN_DRAIN,
    L33Gate.SESSION_NOT_KILLED_IN_DRAIN,
    L33Gate.SESSION_NOT_KILLED_IN_DRAIN,
    L33Gate.SESSION_NOT_KILLED_IN_DRAIN,
    L33Gate.REGAIN_BOUND_NOT_READ,
]


@pytest.mark.parametrize(
    ('changes', 'verdict', 'reason'),
    [
        ({}, Verdict.GREEN, L33Exit79Reason.EXIT_79_WITHIN_REGAIN_BOUND),
        *[
            (changes, verdict, gate)
            for (changes, verdict), gate in zip(_L33_GATES, _L33_GATE_REASONS, strict=True)
        ],
        (
            {'expected_exit': DrainLossExit.DRAIN_ENDS_FIRST, 'older_exit_code': 82},
            Verdict.INCONCLUSIVE,
            L33Exit79Reason.DRAIN_TIMEOUT_ENDS_DRAIN_BEFORE_REGAIN_BOUND,
        ),
        (
            {'expected_exit': DrainLossExit.DRAIN_ENDS_FIRST, 'older_exit_code': 1},
            Verdict.RED,
            L33Exit79Reason.NOT_SUPERSEDED_AT_DRAIN_TIMEOUT,
        ),
        ({'older_exit_code': 82}, Verdict.RED, L33Exit79Reason.NO_EXIT_79),
        ({'older_exited_at': None}, Verdict.RED, L33Exit79Reason.NO_EXIT_79),
        ({'older_exited_at': 1050.0}, Verdict.RED, L33Exit79Reason.EXIT_79_OUTSIDE_REGAIN_BOUND),
        ({'older_exited_at': 1100.0}, Verdict.RED, L33Exit79Reason.EXIT_79_OUTSIDE_REGAIN_BOUND),
        # The exit claim does not depend on the advance.
        (
            {'upgrade_settled': False, 'migrating_at': None},
            Verdict.GREEN,
            L33Exit79Reason.EXIT_79_WITHIN_REGAIN_BOUND,
        ),
    ],
)
def test_l33_exit_79_verdict_paths(
    changes: dict[str, object], verdict: Verdict, reason: L33Gate | L33Exit79Reason
) -> None:
    decision = decide_l33_exit_79_verdict(_l33(**changes))
    assert decision.verdict is verdict
    assert decision.reason == reason.value


def test_l33_owner_gone_wait_keeps_its_gate_sentence() -> None:
    decision = decide_l33_owner_gone_wait_verdict(_l33(post_fault_error='boom'))
    assert (decision.verdict, decision.reason) == (Verdict.INCONCLUSIVE, 'harness: boom')


# ---- L29 ----


def _l29(**changes: object) -> L29Observation:
    base = L29Observation(
        setup_error=None,
        post_fault_error=None,
        older_worker_ids=('w-x1', 'w-x2'),
        older_held_before_migration=2,
        older_held_after_migration=2,
        migration_installed_on=50.0,
        migration_seen_at=50.4,
        newer_took_lock=True,
        older_exits_before_stop=(None, None),
        newer_exit_before_stop=None,
        stop_exit_codes=(0, 0, 0),
        line_unchanged=True,
        producer_error=None,
        sends=(_send('s1', 40.0, 40.1, SendOutcome.APPLIED, 'a'), _send('s2', 55.0, 55.1, SendOutcome.APPLIED, 'b')),
        tasks=(
            _task('a', first_started_at=40.0, worker_id='w-x1'),
            _task('b', first_started_at=55.0, worker_id='w-x1'),
            _task('c', first_started_at=56.0, worker_id='w-x2'),
            _task('d', first_started_at=57.0, worker_id='w-y1'),
        ),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'older_held_before_migration': 1}, Verdict.INCONCLUSIVE),
        ({'older_worker_ids': ()}, Verdict.INCONCLUSIVE),
        (
            {
                'tasks': (
                    _task('b', first_started_at=55.0, worker_id='w-x1'),
                    _task('c', first_started_at=56.0, worker_id='w-x2'),
                ),
            },
            Verdict.INCONCLUSIVE,
        ),
        ({'newer_took_lock': False}, Verdict.RED),
        ({'migration_installed_on': None}, Verdict.RED),
        ({'migration_seen_at': None}, Verdict.RED),
        ({'newer_exit_before_stop': 1}, Verdict.RED),
        ({'producer_error': 'TypeError: x'}, Verdict.RED),
        ({'sends': (_send('s1', 55.0, 55.1, SendOutcome.REFUSED_OTHER, None),)}, Verdict.RED),
        ({'older_held_after_migration': 1}, Verdict.RED),
        ({'older_exits_before_stop': (79, None)}, Verdict.RED),
        ({'stop_exit_codes': (0, 1, 0)}, Verdict.RED),
        ({'line_unchanged': False}, Verdict.RED),
        (
            {
                'tasks': (
                    _task('a', first_started_at=40.0, worker_id='w-x1'),
                    _task('b', first_started_at=55.0, worker_id='w-x1', attempts=2),
                    _task('c', first_started_at=56.0, worker_id='w-x2'),
                ),
            },
            Verdict.RED,
        ),
    ],
)
def test_l29_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l29_verdict(_l29(**changes)).verdict is verdict


def test_l29_each_older_worker_must_start_a_task_after_the_commit() -> None:
    # Every task after the migration ran on the same-line build: an older worker did not continue.
    only_newer = _l29(
        tasks=(
            _task('a', first_started_at=40.0, worker_id='w-x1'),
            _task('d', first_started_at=57.0, worker_id='w-y1'),
        ),
    )
    decision = decide_l29_verdict(only_newer)
    assert decision.verdict is Verdict.RED
    assert decision.reason == "older workers started no task after the migration: ['w-x1', 'w-x2']"
    # "After" is the first read of the bookkeeping row, not installed_on: a start between them
    # does not count.
    between = _l29(
        tasks=(
            _task('a', first_started_at=40.0, worker_id='w-x1'),
            _task('b', first_started_at=50.2, worker_id='w-x1'),
            _task('c', first_started_at=56.0, worker_id='w-x2'),
        ),
    )
    assert decide_l29_verdict(between).verdict is Verdict.RED


def _l29_older(**changes: object) -> L29OlderBuildObservation:
    base = L29OlderBuildObservation(
        setup_error=None,
        post_fault_error=None,
        control_held_before_migration=True,
        migration_seen_at=50.4,
        x3_started_at=80.0,
        line_settled_own_at_start=True,
        x3_took_lock=True,
        x3_exit_before_stop=None,
        x3_start_cause=None,
        x3_worker_id='w-x3',
        install=InstallAdmitted(),
        upgrade_exit_code=0,
        upgrade_outcome='ALREADY_SETTLED',
        sends=tuple(_send(f's{i}', 90.0 + i, 90.1 + i, SendOutcome.APPLIED, f't{i}') for i in range(6)),
        min_sends=6,
        tasks=tuple(_task(f't{i}', worker_id='w-x3') for i in range(6)),
        chain_unchanged_by_older_build=True,
        line_unchanged_by_older_build=True,
        x3_stop_exit=0,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'control_held_before_migration': False}, Verdict.INCONCLUSIVE),
        ({'migration_seen_at': None}, Verdict.INCONCLUSIVE),
        ({'x3_started_at': None}, Verdict.INCONCLUSIVE),
        ({'x3_started_at': 50.42}, Verdict.INCONCLUSIVE),
        ({'line_settled_own_at_start': False}, Verdict.INCONCLUSIVE),
        ({'x3_exit_before_stop': 1, 'x3_start_cause': 'SCHEMA_REFUSED'}, Verdict.RED),
        ({'x3_exit_before_stop': 0}, Verdict.RED),
        ({'x3_took_lock': False}, Verdict.RED),
        ({'x3_worker_id': None}, Verdict.RED),
        ({'install': InstallRefused(error='DatabaseOperationFailed: schema newer')}, Verdict.RED),
        ({'install': InstallNotRun()}, Verdict.INCONCLUSIVE),
        ({'sends': ()}, Verdict.RED),
        (
            {
                'sends': (
                    *(_send(f's{i}', 90.0 + i, 90.1 + i, SendOutcome.APPLIED, f't{i}') for i in range(5)),
                    _send('s5', 95.0, 95.1, SendOutcome.REFUSED_OTHER, None),
                ),
            },
            Verdict.RED,
        ),
        ({'tasks': tuple(_task(f't{i}', worker_id='w-x1') for i in range(6))}, Verdict.RED),
        ({'tasks': tuple(_task(f't{i}', worker_id='w-x3') for i in range(5))}, Verdict.RED),
        ({'chain_unchanged_by_older_build': False}, Verdict.RED),
        ({'line_unchanged_by_older_build': False}, Verdict.RED),
        ({'x3_stop_exit': 1}, Verdict.RED),
        ({'x3_stop_exit': None}, Verdict.RED),
        ({'upgrade_outcome': 'MIGRATION_FAILED', 'upgrade_exit_code': 1}, Verdict.RED),
        ({'upgrade_exit_code': None}, Verdict.RED),
    ],
)
def test_l29_older_build_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    decision = decide_l29_older_build_verdict(_l29_older(**changes))
    assert decision.verdict is verdict
    assert (decision.fault_proof is not None) == (verdict in {Verdict.GREEN, Verdict.RED})


def test_l29_older_build_red_today_names_the_cause() -> None:
    # The program today: the fresh worker of the older build exits 1 with SCHEMA_REFUSED and no
    # lock; its install is refused; no send runs.
    today = _l29_older(
        x3_took_lock=False,
        x3_exit_before_stop=1,
        x3_start_cause='SCHEMA_REFUSED',
        x3_worker_id=None,
        install=InstallRefused(error='DatabaseOperationFailed: SCHEMA_INIT_FAILED'),
        upgrade_exit_code=1,
        upgrade_outcome='MIGRATION_FAILED',
        sends=(),
        tasks=(),
        x3_stop_exit=None,
    )
    decision = decide_l29_older_build_verdict(today)
    assert decision.verdict is Verdict.RED
    assert decision.reason == 'the fresh worker exited 1 before its stop (cause SCHEMA_REFUSED)'


# ---- L31 ----


def _l31(**changes: object) -> L31Observation:
    base = L31Observation(
        setup_error=None,
        post_fault_error=None,
        legacy_worker_ids=('w-1',),
        schema_before_line=True,
        probe_before_ok=True,
        upgrade_exit_code=1,
        upgrade_outcome='WORKERS_WITHOUT_RELEASE_LINE',
        upgrade_report_text='workers w-1 (host-a) run a build without the release line',
        migrations_unchanged=True,
        line_table_absent_after=True,
        control_start_to_lock_s=1.5,
        refusal_allowance_s=36.0,
        new_worker_exit=1,
        new_worker_runtime_s=1.6,
        new_worker_cause='RELEASE_LINE_NOT_YET_ADVANCED',
        new_worker_took_lock=False,
        probe_after_ok=True,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'legacy_worker_ids': ()}, Verdict.INCONCLUSIVE),
        ({'schema_before_line': False}, Verdict.INCONCLUSIVE),
        ({'probe_before_ok': False}, Verdict.INCONCLUSIVE),
        ({'control_start_to_lock_s': None}, Verdict.INCONCLUSIVE),
        ({'upgrade_outcome': 'FIRST_LINE_SETTLED', 'upgrade_exit_code': 0}, Verdict.RED),
        ({'upgrade_report_text': 'workers ?'}, Verdict.RED),
        ({'upgrade_report_text': None}, Verdict.RED),
        ({'migrations_unchanged': False}, Verdict.RED),
        ({'line_table_absent_after': False}, Verdict.RED),
        ({'new_worker_exit': 82}, Verdict.RED),
        ({'new_worker_cause': 'SCHEMA_REFUSED'}, Verdict.RED),
        ({'new_worker_runtime_s': 45.0}, Verdict.RED),
        ({'new_worker_took_lock': True}, Verdict.RED),
        ({'probe_after_ok': False}, Verdict.RED),
    ],
)
def test_l31_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l31_verdict(_l31(**changes)).verdict is verdict


def test_l31_names_the_invariants_it_runs() -> None:
    decision = decide_l31_verdict(_l31())
    assert decision.fault_proof is not None
    assert 'invariants run: INV-1 for the 0.8.2 probe tasks and INV-5' in decision.fault_proof
