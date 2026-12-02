"""Unit tests of the release-line rows: one test per verdict path, the helpers
that parse or decide, and the product constants the rows mirror."""

from __future__ import annotations

import hashlib
from dataclasses import replace
from pathlib import Path

import pytest

from faults.tier1.harness.invariants import (
    ExitExpectation,
    WorkerExitObservation,
    check_worker_exits,
)
from faults.tier1.harness.release_line import (
    LineBuild,
    LineRowAbsent,
    LineTableAbsent,
    StoredLine,
    VerifiedTask,
    VerifyReport,
    VerifyRequest,
    build_venv,
    database_url,
    parse_upgrade_outcome,
    row_database_name,
)
from faults.tier1.harness.release_line_verdicts import (
    DrainLossExit,
    HandshakeObservation,
    L29Observation,
    L31Observation,
    L32MigratingObservation,
    L32WaitObservation,
    L33Observation,
    L34Observation,
    L35Kind,
    L35SharedObservation,
    L35SubcaseObservation,
    SendInAnswer,
    SendOutcome,
    SendRecord,
    SendWindow,
    TaskEnd,
    classify_send_window,
    completed_once,
    crashed_once,
    decide_handshake_verdict,
    decide_l29_verdict,
    decide_l31_verdict,
    decide_l32_migrating_verdict,
    decide_l32_wait_verdict,
    decide_l33_verdict,
    decide_l34_verdict,
    decide_l35_subcase,
    drain_loss_exit,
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
    assert crashed_once(_task(status='FAILED', error_code='WORKER_CRASHED', result_value=None))
    assert not crashed_once(_task(status='FAILED', error_code='TIMEOUT'))


def test_sends_summary_counts_every_outcome() -> None:
    sends = [
        _send('a', 1, 2, SendOutcome.APPLIED, 'a'),
        _send('b', 1, 2, SendOutcome.REFUSED_ADVANCED, 'b'),
    ]
    assert sends_summary(sends) == {'APPLIED': 1, 'REFUSED_ADVANCED': 1, 'REFUSED_OTHER': 0}


# ---- Helpers ----


def test_upgrade_outcome_is_the_last_report_line() -> None:
    text = (
        'INFO waiting\n'
        'horsies upgrade: ADVANCE_IN_PROGRESS: another run holds it\n'
        'horsies upgrade: SETTLED: release line 3, settled from 2\n'
    )
    assert parse_upgrade_outcome(text) == 'SETTLED'
    assert parse_upgrade_outcome('no report here') is None
    assert parse_upgrade_outcome('horsies upgrade: lowercase: x') is None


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
        tasks=(VerifiedTask('a', True, 'COMPLETED', None, 1, 1.5, 2.5, 'rl_ok:x'),),
        listed_task_ids=('a',),
        error=None,
    )
    assert VerifyReport.from_json(report.to_json()) == report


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

    base = BuildIdentity(line=2, migrations=(1000, 1025), task_constraints=frozenset())
    ok_next = BuildIdentity(line=3, migrations=(1000, 1025), task_constraints=frozenset())
    assert identity_mismatch(LineBuild.NEXT_LINE, under_test=base, found=ok_next) is None
    assert identity_mismatch(LineBuild.NEXT_LINE, under_test=base, found=base) is not None
    exclusive = BuildIdentity(
        line=3, migrations=(1000, 1025, 1026), task_constraints=frozenset({'horsies_fault_harness_exclusive'}),
    )
    assert identity_mismatch(LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION, under_test=base, found=exclusive) is None
    assert identity_mismatch(LineBuild.NEXT_LINE_EXCLUSIVE_MIGRATION, under_test=base, found=ok_next) is not None
    online = BuildIdentity(
        line=2, migrations=(1000, 1025, 1026), task_constraints=frozenset({'horsies_fault_harness_online'}),
    )
    assert identity_mismatch(LineBuild.SAME_LINE_ONLINE_MIGRATION, under_test=base, found=online) is None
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


# ---- Mirrored product constants ----


def test_release_line_constants_pinned_to_core() -> None:
    from faults.tier1.tests import release_line_support as support

    migrations_rs = (CORE_SRC / 'broker' / 'migrations.rs').read_text(encoding='utf-8')
    assert f'const INSTALL_LOCK_NAME: &str = "{support.INSTALL_LOCK_NAME}";' in migrations_rs
    assert (
        f'pub const INSTALL_LOCK_WAIT: Duration = Duration::from_secs({int(support.INSTALL_LOCK_WAIT_S)});'
        in migrations_rs
    )
    assert f'ADD CONSTRAINT {support.FAULT_EXCLUSIVE_CONSTRAINT} CHECK (id IS NOT NULL);' in migrations_rs
    assert f'ADD CONSTRAINT {support.FAULT_ONLINE_CONSTRAINT} CHECK (id IS NOT NULL) NOT VALID;' in migrations_rs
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
        newer_exit_code=1,
        newer_runtime_s=4.0,
        refusal_bound_s=51.0,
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
        ({'tasks_after_sent': 0}, Verdict.INCONCLUSIVE),
        ({'newer_exit_code': None}, Verdict.RED),
        ({'newer_exit_code': 82}, Verdict.RED),
        ({'newer_runtime_s': 60.0}, Verdict.RED),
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
        expects_migration=True,
        older_worker_count=2,
        older_held_at_request=2,
        requested_at=10.0,
        drain_end_at=20.0,
        post_drain_observed_at=21.0,
        last_older_lock_held_at=18.0,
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
        tasks=(_task('d1', first_started_at=11.5), _task('d2', first_started_at=40.0)),
        listed_task_ids=('d1', 'd2'),
        newer_worker_started_at=30.0,
        stop_claim_bound_s=8.0,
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
        ({'post_drain_observed_at': None}, Verdict.INCONCLUSIVE),
        ({'drain_end_at': None}, Verdict.INCONCLUSIVE),
        ({'older_held_at_request': 1}, Verdict.INCONCLUSIVE),
        ({'sends': ()}, Verdict.INCONCLUSIVE),
        ({'min_after_migrating_sends': 9}, Verdict.INCONCLUSIVE),
        ({'newer_worker_started_at': None}, Verdict.INCONCLUSIVE),
        ({'tasks': (_task('d1', first_started_at=11.5), _task('d2', first_started_at=15.0))}, Verdict.INCONCLUSIVE),
        ({'last_older_lock_held_at': 20.5}, Verdict.RED),
        ({'older_exit_codes': (82, 1)}, Verdict.RED),
        ({'older_rows_left': 1}, Verdict.RED),
        ({'upgrade_outcome': 'OLDER_LINE_WORKERS_LIVE'}, Verdict.RED),
        ({'settled_line_after': 2}, Verdict.RED),
        ({'migrations_after': (1000, 1025)}, Verdict.RED),
        ({'fault_constraint_present': False}, Verdict.RED),
        ({'listed_task_ids': ('d1', 'd2', 'r0')}, Verdict.RED),
        ({'tasks': (_task('d1', first_started_at=11.5), _task('d2', first_started_at=40.0, attempts=2))}, Verdict.RED),
        (
            {
                'tasks': (
                    _task('d1', first_started_at=11.5),
                    _task('d2', first_started_at=40.0),
                    _task('d3', first_started_at=25.0),
                ),
            },
            Verdict.RED,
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


# ---- L35 ----


def _shared(**changes: object) -> L35SharedObservation:
    base = L35SharedObservation(
        setup_error=None,
        post_fault_error=None,
        requested_at=10.0,
        migrating_at=20.0,
        migrating_observed_at=21.0,
        upgrade_settled=True,
        unexpected_listed_task_ids=(),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


def _sub(kind: L35Kind, **changes: object) -> L35SubcaseObservation:
    drain = kind is L35Kind.DRAIN_READ_COMMITTED
    base = L35SubcaseObservation(
        kind=kind,
        ran=True,
        send_started_at=11.0 if drain else 22.0,
        send_ended_at=11.5 if drain else 22.5,
        snapshot_at=15.0 if kind is L35Kind.MIGRATING_REPEATABLE_READ else None,
        answer=SendInAnswer.QUEUED if drain else SendInAnswer.LINE_ADVANCED,
        answer_code=None,
        fence_answered=not drain,
        committed_after=True,
        task_completed_once=drain,
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('kind', 'shared', 'sub', 'verdict'),
    [
        (L35Kind.DRAIN_READ_COMMITTED, {}, {}, Verdict.GREEN),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {}, Verdict.GREEN),
        (L35Kind.MIGRATING_REPEATABLE_READ, {}, {}, Verdict.GREEN),
        (L35Kind.DRAIN_READ_COMMITTED, {'setup_error': 'x'}, {}, Verdict.SETUP_FAILED),
        (L35Kind.DRAIN_READ_COMMITTED, {'post_fault_error': 'x'}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {'migrating_observed_at': None}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {}, {'ran': False}, Verdict.INCONCLUSIVE),
        (L35Kind.MIGRATING_READ_COMMITTED, {'upgrade_settled': False}, {}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'send_ended_at': 20.5}, Verdict.INCONCLUSIVE),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'answer': SendInAnswer.LINE_ADVANCED}, Verdict.RED),
        (L35Kind.DRAIN_READ_COMMITTED, {}, {'task_completed_once': False}, Verdict.RED),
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
        killed_during_drain=True,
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


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'killed_during_drain': False}, Verdict.INCONCLUSIVE),
        ({'recorded_regain_bound_ms': None}, Verdict.INCONCLUSIVE),
        ({'migrating_at': None}, Verdict.INCONCLUSIVE),
        (
            {'expected_exit': DrainLossExit.DRAIN_ENDS_FIRST, 'older_exit_code': 82},
            Verdict.INCONCLUSIVE,
        ),
        ({'expected_exit': DrainLossExit.DRAIN_ENDS_FIRST, 'older_exit_code': 1}, Verdict.RED),
        ({'regained_after_kill': True}, Verdict.RED),
        ({'migrating_at': 1100.0}, Verdict.RED),
        ({'migrating_at': 1200.0}, Verdict.RED),
        ({'upgrade_settled': False}, Verdict.RED),
        ({'held_task': None}, Verdict.RED),
        ({'older_exit_code': 82}, Verdict.RED),
        ({'older_exited_at': 1050.0}, Verdict.RED),
        ({'older_exited_at': 1100.0}, Verdict.RED),
    ],
)
def test_l33_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l33_verdict(_l33(**changes)).verdict is verdict


# ---- L29 ----


def _l29(**changes: object) -> L29Observation:
    base = L29Observation(
        setup_error=None,
        post_fault_error=None,
        older_worker_count=2,
        older_held_before_migration=2,
        older_held_after_migration=2,
        migration_applied_at=50.0,
        newer_took_lock=True,
        older_exits_before_stop=(None, None),
        newer_exit_before_stop=None,
        stop_exit_codes=(0, 0, 0),
        line_unchanged=True,
        tasks_started_before_migration=3,
        tasks_started_after_migration=3,
        tasks=(_task(),),
    )
    return replace(base, **changes)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ('changes', 'verdict'),
    [
        ({}, Verdict.GREEN),
        ({'setup_error': 'x'}, Verdict.SETUP_FAILED),
        ({'post_fault_error': 'x'}, Verdict.INCONCLUSIVE),
        ({'older_held_before_migration': 1}, Verdict.INCONCLUSIVE),
        ({'tasks_started_after_migration': 0}, Verdict.INCONCLUSIVE),
        ({'newer_took_lock': False}, Verdict.RED),
        ({'migration_applied_at': None}, Verdict.RED),
        ({'newer_exit_before_stop': 1}, Verdict.RED),
        ({'older_held_after_migration': 1}, Verdict.RED),
        ({'older_exits_before_stop': (79, None)}, Verdict.RED),
        ({'stop_exit_codes': (0, 1, 0)}, Verdict.RED),
        ({'line_unchanged': False}, Verdict.RED),
        ({'tasks': (_task(attempts=2),)}, Verdict.RED),
    ],
)
def test_l29_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l29_verdict(_l29(**changes)).verdict is verdict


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
        upgrade_report='horsies upgrade: WORKERS_WITHOUT_RELEASE_LINE: workers w-1 run a build',
        migrations_unchanged=True,
        line_table_absent_after=True,
        new_worker_exit=1,
        new_worker_runtime_s=3.0,
        refusal_bound_s=51.0,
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
        ({'upgrade_outcome': 'FIRST_LINE_SETTLED', 'upgrade_exit_code': 0}, Verdict.RED),
        ({'upgrade_report': 'horsies upgrade: WORKERS_WITHOUT_RELEASE_LINE: workers ?'}, Verdict.RED),
        ({'migrations_unchanged': False}, Verdict.RED),
        ({'line_table_absent_after': False}, Verdict.RED),
        ({'new_worker_exit': 82}, Verdict.RED),
        ({'new_worker_runtime_s': 99.0}, Verdict.RED),
        ({'new_worker_took_lock': True}, Verdict.RED),
        ({'probe_after_ok': False}, Verdict.RED),
    ],
)
def test_l31_verdict_paths(changes: dict[str, object], verdict: Verdict) -> None:
    assert decide_l31_verdict(_l31(**changes)).verdict is verdict
