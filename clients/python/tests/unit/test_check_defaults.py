"""`check` lists every default that a definition uses, and `perennial check` prints each one as a line.

The core gives the list; the three clients print the same line for it: `[DEFAULT] <option> (<subject>): <value>`. The exit
statuses of the command are the closed `CheckExitCode` set of the core.
"""

from __future__ import annotations

import sys
import types
from datetime import timedelta
from pathlib import Path
from typing import Final, cast
from zoneinfo import ZoneInfo

import pytest

import perennial

import perennial.sets
import perennial._core as _core
from perennial import (
    AsyncAttempt,
    AsyncWorkflowContext,
    DefaultedOption,
    DefinitionDefaults,
    Definitions,
    Err,
    Execution,
    Ok,
    Queue,
    Retention,
    Retry,
    TaskResult,
    UsedDefault,
    WorkflowResult,
)
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from perennial.core import cli as cli_mod

SECOND: Final = timedelta(seconds=1)

ALL_DEFAULTS: Final = (
    UsedDefault(DefaultedOption.QUEUE, 'default (priority 50)'),
    UsedDefault(DefaultedOption.RETRY, 'none (at most one attempt)'),
    UsedDefault(DefaultedOption.RETENTION, '7 days'),
    UsedDefault(DefaultedOption.CANCEL_GRACE, '5 s'),
    UsedDefault(DefaultedOption.OUTPUT_LIMIT, '1 GiB'),
)


def _definitions(default_retention: Retention = Retention.days(7)) -> Definitions:
    @perennial.task('plain_task', execution=Execution.SHARED, timeout=10 * SECOND)
    async def plain_task(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @perennial.task(
        'named_task',
        execution=Execution.SHARED,
        timeout=10 * SECOND,
        queue=Queue('named_queue', priority=10),
        retry=Retry.fixed(max_attempts=2, delay=2 * SECOND, on=(perennial.BuiltInCode.TASK_TIMEOUT,)),
        retention=Retention.days(30),
        cancel_grace=2 * SECOND,
        output_limit=perennial.OutputLimit.at_most_bytes(1_000_000),
    )
    async def named_task(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @perennial.durable_function('plain_flow', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)))
    async def plain_flow(ctx: AsyncWorkflowContext, value: int) -> WorkflowResult[int]:
        _ = ctx
        return Ok(value)

    return Definitions(
        tasks=(plain_task, named_task), workflows=(plain_flow,), default_retention=default_retention
    )


def _passed(definitions: Definitions) -> perennial.CheckPassed:
    answer = perennial.check(definitions)
    assert isinstance(answer, Ok), answer
    return answer.value


def test_check_lists_the_defaults_that_each_definition_uses() -> None:
    """A definition that names only the required parts uses all five defaults; a definition that names each option
    uses none; a workflow version has the queue and the retention."""
    assert _passed(_definitions()).defaults == (
        DefinitionDefaults(subject=perennial.CheckSubject(text='task plain_task'), used=ALL_DEFAULTS),
        DefinitionDefaults(
            subject=perennial.CheckSubject(text='workflow plain_flow version 1'),
            used=(ALL_DEFAULTS[0], ALL_DEFAULTS[2]),
        ),
    )


def test_a_default_retention_of_the_definitions_is_the_retention_that_check_lists() -> None:
    listed = _passed(_definitions(Retention.days(14))).defaults
    assert UsedDefault(DefaultedOption.RETENTION, '14 days') in listed[0].used


def test_explicit_default_values_are_not_listed_and_isolated_leave_to_body_has_no_grace() -> None:
    @perennial.task(
        'explicit_defaults',
        execution=Execution.SHARED,
        timeout=10 * SECOND,
        queue=Queue.DEFAULT,
        retry=Retry.none(),
        retention=Retention.days(7),
        cancel_grace=5 * SECOND,
        output_limit=perennial.OutputLimit.at_most_bytes(1_073_741_824),
    )
    async def explicit_defaults(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @perennial.task('iso_default', execution=Execution.ISOLATED, timeout=10 * SECOND)
    def iso_default(attempt: perennial.Attempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    @perennial.task(
        'iso_leave',
        execution=Execution.ISOLATED,
        timeout=10 * SECOND,
        on_stop_request=perennial.OnStopRequest.LEAVE_TO_BODY,
    )
    def iso_leave(attempt: perennial.Attempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    passed = _passed(Definitions(tasks=(explicit_defaults, iso_default, iso_leave)))
    by_subject = {entry.subject.text: entry.used for entry in passed.defaults}
    assert 'task explicit_defaults' not in by_subject
    assert UsedDefault(DefaultedOption.CANCEL_GRACE, '5 s') in by_subject['task iso_default']
    assert all(u.option is not DefaultedOption.CANCEL_GRACE for u in by_subject['task iso_leave'])


def test_live_check_carries_static_findings_into_output_and_exit_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    location = perennial.NoSourceLocation(cause=perennial.NoSourceCause.NOT_CAPTURED)
    static_finding = perennial.ConfigProblem(
        code=perennial.CheckProblemCode.BODY_SOURCE_NOT_AVAILABLE,
        severity='FINDING',
        subject=perennial.CheckSubject(text='workflow f version 1'),
        detail='no source',
        location=location,
    )
    live_finding = perennial.ConfigProblem(
        code=perennial.CheckProblemCode.SYNCHRONOUS_REPLICATION_OFF,
        severity='FINDING',
        subject=perennial.CheckSubject(text='database'),
        detail='off',
        location=location,
    )
    live_problem = perennial.ConfigProblem(
        code=perennial.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF,
        severity='PROBLEM',
        subject=perennial.CheckSubject(text='database'),
        detail='off',
        location=location,
    )

    def run_live_check(live_outcome: perennial.sets.LiveCheckOutcome) -> int:
        created = perennial.Perennial.create(
            _definitions(), database=perennial.Database(url='postgresql://postgres@127.0.0.1:55433/db')
        )
        assert isinstance(created, Ok), created
        app = created.value

        # SAFETY: the monkeypatch replaces the method on the bound ops object; the test ignores the self argument
        def fake_check_live(_self: perennial.Ops) -> perennial.sets.LiveCheckOutcome:
            return live_outcome

        def fake_check(_definitions: perennial.Definitions) -> Ok[perennial.CheckPassed] | Err[perennial.InvalidConfig]:
            return Ok(
                perennial.CheckPassed(
                    definitions=0, builders_run=0, findings=(static_finding,), defaults=()
                )
            )

        def fake_load(_locator: str) -> perennial.Perennial:
            return app

        monkeypatch.setattr(type(app.ops), 'check_live', fake_check_live)
        def fake_oldest_transaction_line(_app: perennial.Perennial) -> str:
            return '[TRANSACTION] the line of the core'

        monkeypatch.setattr(cli_mod, '_oldest_transaction_line', fake_oldest_transaction_line)
        monkeypatch.setattr(cli_mod, 'check', fake_check)
        monkeypatch.setattr(cli_mod, 'load_app_object', fake_load)
        return cli_mod.main(['check', '--live', 'unused:APP'])

    assert run_live_check(perennial.LiveCheckPassed(installation='inst-1', short_samples=())) == 7
    out = capsys.readouterr()
    assert out.out == 'installation id: inst-1\n[TRANSACTION] the line of the core\nlive check passed\n'
    assert out.err == (
        '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Ship the source of the body with the app, so that the check can scan it.\n'
    )

    assert (
        run_live_check(
            perennial.LiveCheckReport(problems=(), findings=(live_finding,), installation='inst-1', short_samples=())
        )
        == 7
    )
    out = capsys.readouterr()
    assert out.out == 'installation id: inst-1\n[TRANSACTION] the line of the core\n'
    assert out.err == (
        '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Ship the source of the body with the app, so that the check can scan it.\n'
        '[FINDING] SYNCHRONOUS_REPLICATION_OFF (database): off\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.\n'
    )

    assert (
        run_live_check(
            perennial.LiveCheckReport(problems=(live_problem,), findings=(), installation='inst-1', short_samples=())
        )
        == 8
    )
    out = capsys.readouterr()
    assert out.out == 'installation id: inst-1\n[TRANSACTION] the line of the core\n'
    assert out.err == (
        '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Ship the source of the body with the app, so that the check can scan it.\n'
        '[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (database): off\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.\n'
    )

    subj = perennial.ReasonSubject(call=perennial.CallName.CHECK_LIVE, target=None)
    assert (
        run_live_check(
            # SAFETY: the live check of a database read reports a TransientError of its read-transient codes; the test builds that answer.
            cast(
                'perennial.sets.LiveCheckOutcome',
                perennial.NotChecked(
                    reason=perennial.TransientError(
                        code=perennial.TransientCode.DATABASE_UNREACHABLE, subject=subj, detail='no route'
                    )
                ),
            )
        )
        == 4
    )
    out = capsys.readouterr()
    assert out.err == (
        '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Ship the source of the body with the app, so that the check can scan it.\n'
        'transient error (DATABASE_UNREACHABLE): no route\n'
    )

    assert (
        run_live_check(
            # SAFETY: the live check of a database read reports a DeployError of its read-deploy codes; the test builds that answer.
            cast(
                'perennial.sets.LiveCheckOutcome',
                perennial.NotChecked(
                    reason=perennial.DeployError(
                        code=perennial.DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, subject=subj, detail='no schema'
                    )
                ),
            )
        )
        == 3
    )
    out = capsys.readouterr()
    assert out.err == (
        '[FINDING] BODY_SOURCE_NOT_AVAILABLE (workflow f version 1): no source\n'
        '  --> no source: the client could not read the site\n'
        '  = fix: Ship the source of the body with the app, so that the check can scan it.\n'
        'deploy error (DATABASE_SCHEMA_OBJECT_MISSING): no schema\n'
    )


def _install(monkeypatch: pytest.MonkeyPatch, definitions: Definitions) -> str:
    module = types.ModuleType('_perennial_check_defaults_mod')
    # kein-slop: ignore[no-dynamic-getattr] -- the fake module holds one attribute with a fixed name
    module.__dict__['DEFS'] = definitions
    monkeypatch.setitem(sys.modules, module.__name__, module)
    return f'{module.__name__}:DEFS'


def test_the_check_command_prints_one_line_for_each_default_and_exits_0(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    locator = _install(monkeypatch, _definitions())
    assert cli_mod.main(['check', locator]) == cli_mod.EXIT_OK
    out = capsys.readouterr()
    assert out.out.splitlines() == [
        'check passed: 3 definitions, 0 builders',
        '[DEFAULT] queue (task plain_task): default (priority 50)',
        '[DEFAULT] retry (task plain_task): none (at most one attempt)',
        '[DEFAULT] retention (task plain_task): 7 days',
        '[DEFAULT] cancel_grace (task plain_task): 5 s',
        '[DEFAULT] output_limit (task plain_task): 1 GiB',
        '[DEFAULT] queue (workflow plain_flow version 1): default (priority 50)',
        '[DEFAULT] retention (workflow plain_flow version 1): 7 days',
    ]
    assert out.err == ''


def _worker(*, short: bool) -> perennial.Worker:
    second = timedelta(seconds=1)
    shared = perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * second)
    policy = perennial.WorkflowPolicy(wake_up_crash_limit=5)
    if not short:
        return perennial.Worker('lost_worker_line', shared_async=shared, workflows=policy)
    return perennial.Worker(
        'lost_worker_line',
        shared_async=shared,
        workflows=policy,
        beat_interval=second,
        self_stop_after=3 * second,
        liveness_margin=second,
    )


@pytest.mark.parametrize('app_class', [perennial.AsyncPerennial, perennial.Perennial])
@pytest.mark.parametrize(
    ('worker', 'lines'),
    [
        pytest.param(
            _worker(short=False),
            [
                '[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s '
                '+ kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s '
                '(+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)'
            ],
            id='default_times',
        ),
        pytest.param(
            _worker(short=True),
            [
                '[WORKER] a lost worker is declared dead after 10 s (self_stop_after 3 s + beat_interval 1 s '
                '+ kill of the children 5 s + liveness_margin 1 s); its running work is recovered within 19 s '
                '(+ beat_interval 1 s + kill of the children 5 s + 3 recovery turns of 1 s)'
            ],
            id='short_times',
        ),
        pytest.param(None, [], id='no_worker'),
    ],
)
def test_the_check_of_an_app_says_when_a_lost_worker_is_dead_and_its_work_recovered(
    app_class: type[perennial.AsyncPerennial] | type[perennial.Perennial],
    worker: perennial.Worker | None,
    lines: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    database = perennial.Database(url='postgresql://postgres@127.0.0.1:1/unused')
    created = app_class.create(_definitions(), database=database, worker=worker)
    assert isinstance(created, Ok), created
    module = types.ModuleType('_perennial_check_lost_worker_mod')
    vars(module).update(APP=created.value)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    assert cli_mod.main(['check', f'{module.__name__}:APP']) == cli_mod.EXIT_OK
    out = capsys.readouterr()
    assert [line for line in out.out.splitlines() if line.startswith('[WORKER]')] == lines
    assert out.out.splitlines()[-1:] == (lines or ['[DEFAULT] retention (workflow plain_flow version 1): 7 days'])


def _with_a_schedule() -> Definitions:
    @perennial.task('ticked', execution=Execution.SHARED, timeout=10 * SECOND)
    async def ticked(attempt: AsyncAttempt, value: int) -> TaskResult[int]:
        _ = attempt
        return Ok(value)

    every_second = perennial.Schedule(
        'each_second', ticked, 1, pattern=perennial.SchedulePattern.interval(SECOND), timezone=ZoneInfo('UTC'), catch_up=1
    )
    return Definitions(tasks=(ticked,), schedules=perennial.ScheduleSet('billing', (every_second,)))


@pytest.mark.parametrize('app_class', [perennial.AsyncPerennial, perennial.Perennial])
@pytest.mark.parametrize('scheduler', [None, perennial.Scheduler()])
def test_the_check_of_an_app_names_a_worker_that_lists_schedules_and_has_no_scheduler_and_create_takes_it(
    app_class: type[perennial.AsyncPerennial] | type[perennial.Perennial],
    scheduler: perennial.Scheduler | None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    database = perennial.Database(url='postgresql://postgres@127.0.0.1:1/unused')
    created = app_class.create(_with_a_schedule(), database=database, worker=_worker(short=False), scheduler=scheduler)
    assert isinstance(created, Ok), created
    module = types.ModuleType('_perennial_check_scheduler_mod')
    vars(module).update(APP=created.value)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    status = cli_mod.main(['check', f'{module.__name__}:APP'])
    listed = capsys.readouterr().err.splitlines()
    if scheduler is not None:
        assert (status, listed) == (cli_mod.EXIT_OK, [])
        return
    assert status == cli_mod.EXIT_FINDINGS
    finding, place, fix = listed
    assert finding == (
        '[FINDING] WORKER_HAS_NO_SCHEDULER (worker profile lost_worker_line): the schedule set billing lists 1 '
        'schedule(s), and the app has no scheduler: they do not fire on this worker'
    )
    # The command names a file below its working folder by the short path.
    file, _line, _column = place.removeprefix('  --> ').rsplit(':', 2)
    assert Path(file).resolve() == Path(__file__).resolve(), place
    assert fix == (
        '  = fix: Pass `scheduler=Scheduler()` to the app if this worker must fire these schedules. '
        'If another worker fires them, nothing is wrong.'
    )


def test_the_exit_statuses_of_the_check_command_are_the_closed_set_of_the_core() -> None:
    assert [
        cli_mod.EXIT_OK,
        cli_mod.EXIT_DEPLOYMENT_PROBLEM,
        cli_mod.EXIT_TRANSIENT,
        cli_mod.EXIT_IMPORT_ERROR,
        cli_mod.EXIT_FINDINGS,
        cli_mod.EXIT_PROBLEMS,
        cli_mod.EXIT_DEPLOYMENT_PROBLEM_MAY_CLEAR,
        cli_mod.EXIT_USAGE_INVALID,
        cli_mod.EXIT_CHECK_CRASHED,
    ] == [0, 3, 4, 6, 7, 8, 9, 64, 70]
    worker_numbers = {number: code for code, number in WORKER_EXIT_CODE_NUMBERS.items()}
    # A number that both commands give means the same; findings and problems have numbers that no worker gives.
    assert worker_numbers[cli_mod.EXIT_DEPLOYMENT_PROBLEM] is WorkerExitCode.DEPLOYMENT_PROBLEM
    assert worker_numbers[cli_mod.EXIT_DEPLOYMENT_PROBLEM_MAY_CLEAR] is WorkerExitCode.DEPLOYMENT_PROBLEM_MAY_CLEAR
    assert worker_numbers[cli_mod.EXIT_TRANSIENT] is WorkerExitCode.TRANSIENT_ERROR
    assert worker_numbers[cli_mod.EXIT_IMPORT_ERROR] is WorkerExitCode.MODULE_IMPORT_FAILED
    assert not {cli_mod.EXIT_FINDINGS, cli_mod.EXIT_PROBLEMS} & worker_numbers.keys()
    assert cli_mod.EXIT_CHECK_CRASHED == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.WORKER_DEFECT]
    assert cli_mod.EXIT_USAGE_INVALID == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.USAGE_INVALID]
    assert [_core.check_exit_code_named(name) for name in ('PASSED', 'FINDINGS', 'PROBLEMS', 'TRANSIENT')] == [0, 7, 8, 4]
    with pytest.raises(ValueError, match='unknown check exit code'):
        _core.check_exit_code_named('passed')


def test_a_list_of_problems_and_findings_ends_by_its_worst_entry() -> None:
    assert _core.check_exit_code_of_listed(0, 0) == 0
    assert _core.check_exit_code_of_listed(0, 3) == 7
    assert _core.check_exit_code_of_listed(1, 0) == 8
    assert _core.check_exit_code_of_listed(2, 5) == 8


def test_a_refused_live_check_ends_by_whether_its_cause_can_pass() -> None:
    def exit_of(code: str) -> int:
        report = _core.render_live_check_report('DEPLOY_REFUSAL', None, None, [], [], code, 'refused')
        exit_code = report['exit_code']
        assert isinstance(exit_code, int)
        return exit_code

    assert exit_of('DATABASE_SCHEMA_OBJECT_MISSING') == 3
    assert exit_of('DATABASE_SERVER_DISK_FULL') == 9
    with pytest.raises(ValueError, match='unknown deployment code'):
        exit_of('OTHER')
