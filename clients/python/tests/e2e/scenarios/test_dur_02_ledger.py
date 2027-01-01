# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-02 (durable): ledger posting through inline steps and database steps, with a worker killed inside an
inline step without retry, inside an inline step that retries a loss, and inside an open database-step transaction; a
child process killed inside an inline step; and a connection that breaks inside an open database-step transaction."""

from __future__ import annotations

import dataclasses
import signal
from datetime import timedelta
from typing import Any, Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    step_numbers_of_kind,
    wait_for_end,
)
from tests.e2e.scenarios.helpers_f import start_workflow
from tests.e2e.scenarios.helpers_g import pass_database_time, pids_of
from tests.e2e.scenarios.lost_sessions import end_session, end_waiting_session, held_writes
from tests.e2e.scenarios.mix import kill_child
from tests.e2e.scenarios.programs import ledger_posting as lp
from tests.e2e.scenarios.programs.common import WAKE_UP_CRASH_LIMIT, Mode
from tests.e2e.scenarios.test_flt_04_frozen_worker import wait_db_step_backend
from tests.ss_support import uuid_of

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
ENTRY: Final = 'p1'
LOCATOR: Final = 'tests.e2e.scenarios.programs.ledger_posting:app_{mode}'

# The specification of DUR-02, written out from the scenario (not read from the program under test).
EXPECTED_POSTED: Final = lp.Posted(
    entry_id=ENTRY,
    fee='COMPLETED Fee',
    fx='COMPLETED FxQuote',
    limits='FEE_SERVICE_BUSY',
    sign='ATTEMPT_LOST_WITH_WORKER',
    stamp='COMPLETED Stamped',
    entry='COMPLETED EntryPosted',
    reject='ENTRY_REJECTED',
    flaky='COMPLETED EntryFlaked',
    bad='UNHANDLED_EXCEPTION',
)
EXPECTED_EFFECTS: Final = {
    'fee': {ENTRY}, 'fx': {ENTRY}, 'stamp': {ENTRY}, 'notify': {ENTRY}, 'reconcile': {ENTRY},
}
"""sign never applies its effect: its only attempt is lost and a lost attempt of a step without retry is not run again."""
EXPECTED_BODY_STARTS: Final = {
    ('compute_fee', ENTRY): 3, ('quote_fx', ENTRY): 2, ('check_limits', ENTRY): 2, ('sign', ENTRY): 1,
    ('stamp', ENTRY): 2, ('notify', ENTRY): 1, ('reconcile', ENTRY): 1, (lp.POST_ENTRY_OPEN, ENTRY): 2,
}
EXPECTED_DB_STEP_STARTS: Final = {'post_entry': 2, 'reject_entry': 1, 'flaky_entry': 2, 'bad_entry': 1}
"""post_entry: the killed transaction and the run after it. flaky_entry: attempt 1 (rolled back) and attempt 2."""
EXPECTED_ROWS: Final = [(ENTRY, 'flaky', 2), (ENTRY, 'post', 2)]
"""The rows that committed: post_entry of its second start, flaky_entry of its second attempt. reject_entry and
bad_entry rolled back; the killed transaction of post_entry left none."""


async def wait_for_body(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, url: str, body: str, *, count: int, what: str
) -> list[ledger.BodyStart]:
    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, body)
        return starts if len(starts) >= count else None

    try:
        return await wait_until(read, bound=RECOVERY_BOUND, what=what)
    except AssertionError as missing:
        raise AssertionError(f'{missing}; {await describe_run(app, run)}; db step starts {lp.db_step_starts(url)}') from missing


async def kill_and_replace(
    scenario: Scenario, app: perennial.AsyncPerennial, victim: WorkerProcess, locator: str, name: str
) -> tuple[WorkerProcess, set[int]]:
    """SIGKILL the worker tree of `victim`, start a fresh worker, and wait until it is live. Gives the new worker and
    the pids of the killed tree."""
    pids = {p.pid for p in victim.descendants()} | {victim.pid}
    victim.kill_tree()
    replacement = scenario.workers.start(locator, name=name)
    await live_worker_id(app, replacement.pid)
    return replacement, pids


def check_attempt_end(attempt: perennial.AttemptFacts, expected_code: str | None, subject: str) -> None:
    """One attempt that the body ended with a declared error (`expected_code` is its code) or completed (None)."""
    # guarantee: D06p
    assert isinstance(attempt, perennial.AttemptEnded), f'{subject}: {attempt}'
    if expected_code is None:
        # guarantee: D07p
        assert isinstance(attempt.end, perennial.AttemptCompleted), f'{subject}: {attempt}'
        return
    # guarantee: D08p
    assert isinstance(attempt.end, perennial.AttemptFailed), f'{subject}: {attempt}'
    # guarantee: D11p
    assert attempt.end.error.code == expected_code, f'{subject}: {attempt}'


type EndFacts = tuple[perennial.BuiltInCode | None, perennial.ChildProcessExitKind | None, int | None]


def end_facts(attempt: perennial.AttemptFacts) -> EndFacts:
    """How an ended attempt says that it ended: its built-in code, and the exit of its child process."""
    assert isinstance(attempt, perennial.AttemptEnded), attempt
    return attempt.ended_how, attempt.exit_kind, attempt.exit_value


BODY_ENDED: Final[EndFacts] = (None, None, None)
"""The end facts of a body that returned a value or a declared error: no built-in code, and its process did not exit."""
LOST_WITH_WORKER: Final[EndFacts] = (perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, None, None)
"""The end facts of an attempt whose worker died: no process was left to see how the child process ended."""


def attempt_generations(url: str, run: perennial.AnyTaskRunRef) -> dict[int, int]:
    """The wake-up generation that each ended attempt of a step's task run recorded, by attempt number, from the rows of
    the attempts: no public read gives it."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT attempt, claim_generation FROM perennial.perennial_task_run_superseded_attempts WHERE task_run_id = %(run)s'
            ' UNION ALL'
            ' SELECT final_attempt, claim_generation FROM perennial.perennial_task_run_ends WHERE task_run_id = %(run)s',
            {'run': uuid_of(run)},
        ).fetchall()
    return {number: generation for number, generation in rows}


def wake_ups_around(attempt: perennial.AttemptFacts, wake_ups: list[perennial.WakeUpEndedEvent]) -> list[perennial.WakeUpEndedEvent]:
    """The wake-ups of the run that were running when the attempt began (they never overlap: one at the most)."""
    began_at = attempt.began_at
    return [w for w in wake_ups if began_at is not None and w.began_at <= began_at <= w.ended_at]


async def transfer_tries(url: str, transfer_id: str, count: int) -> list[ledger.BodyStart]:
    """The starts of the step body transfer that hold its transaction open: `count`, or fewer after `STEP_BOUND`."""
    seen: list[ledger.BodyStart] = []

    async def read() -> bool | None:
        seen[:] = [start for start in ledger.body_starts(url, lp.TRANSFER_OPEN) if start.key == transfer_id]
        return True if len(seen) >= count else None

    try:
        await wait_until(read, bound=STEP_BOUND, what=f'{count} tries of {transfer_id}')
    except AssertionError:
        return seen
    return seen


RETRY_MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
"""The modes of a test whose inline bodies count their attempts (compute_fee completes on its third attempt)."""
DB_PART_MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
INLINE_DEFINITIONS: Final = ('compute_fee', 'quote_fx', 'check_limits', 'sign', 'stamp')
DB_PART_POSTED: Final = dataclasses.replace(EXPECTED_POSTED, sign='COMPLETED Signed')
"""Part two opens the gates of sign and stamp before the run: sign completes on its only attempt."""
DB_PART_EFFECTS: Final = {**EXPECTED_EFFECTS, 'sign': {ENTRY}}
DB_PART_BODY_STARTS: Final = {**EXPECTED_BODY_STARTS, ('stamp', ENTRY): 1}
"""Part two kills no inline step: stamp starts once."""


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', RETRY_MODE_PARAMS)
async def test_dur_02_inline_steps_follow_their_retry_policies_through_two_worker_kills(
    scenario: Scenario, mode: Mode
) -> None:
    """Part one of DUR-02: the inline steps, their retry policies and the first two kills. The database-step part is
    test_dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction."""
    prog = lp.program(mode)
    locator = LOCATOR.format(mode=mode.value)
    w1 = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        id_w1 = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        # guarantee: O05p
        assert isinstance(started, perennial.Started), started
        run = started.run

        sign_starts = await wait_for_body(app, run, scenario.url, 'sign', count=1, what='sign standing at its gate')
        w2, pids_w1 = await kill_and_replace(scenario, app, w1, locator, 'w2')
        # guarantee: O06p
        assert sign_starts[0].pid in pids_w1
        id_w2 = await live_worker_id(app, w2.pid)
        ledger.open_gate(scenario.url, lp.GATE_SIGN)

        # stamp starts in a wake-up after the recovery of kill 1: the lost wake-up of w1 is in the history from then on.
        stamp_starts = await wait_for_body(app, run, scenario.url, 'stamp', count=1, what='stamp standing at its gate')
        lost_wake_ups_w1 = await inv.check_lost_wake_ups(app, run, id_w1, require_loss=True)
        # guarantee: O07p
        assert lost_wake_ups_w1 == 1, f'kill 1 lost {lost_wake_ups_w1} wake-ups of the run, expected 1'
        w3, pids_w2 = await kill_and_replace(scenario, app, w2, locator, 'w3')
        # guarantee: O08p
        assert stamp_starts[0].pid in pids_w2
        await live_worker_id(app, w3.pid)
        ledger.open_gate(scenario.url, lp.GATE_STAMP)

        async def stamp_second_start_or_end() -> str | None:
            if len(ledger.body_starts(scenario.url, 'stamp')) >= 2:
                return 'retried'
            end = await app.wait(run, max_wait=timedelta(0))
            return None if isinstance(end, perennial.StillOpen) else f'run ended without the stamp retry: {end}'

        outcome = await wait_until(
            stamp_second_start_or_end, bound=RECOVERY_BOUND, what='the lost attempt of stamp retried'
        )
        # guarantee: O11p
        assert outcome == 'retried', outcome

        inline_numbers = await step_numbers_of_kind(app, run, perennial.StepKind.INLINE_TASK)
        # guarantee: B49
        assert len(inline_numbers) == len(INLINE_DEFINITIONS), inline_numbers
        definitions = {
            'compute_fee': prog.compute_fee, 'quote_fx': prog.quote_fx, 'check_limits': prog.check_limits,
            'sign': prog.sign, 'stamp': prog.stamp,
        }
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        attempts: dict[str, tuple[Any, ...]] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for number, (name, definition) in zip(inline_numbers, definitions.items(), strict=True):
            made = await inv.step_run_id(app, run, number, definition)
            # guarantee: RR4
            assert made is not None, f'step {number} ({name}) made no run'
            ref = perennial.TaskRunRef.of_id(made)
            task_runs[(name, ENTRY)] = ref
            attempts[name] = await inv.attempts(app, ref)

        async def stamp_done() -> bool | None:
            facts = await inv.attempts(app, task_runs[('stamp', ENTRY)])
            if len(facts) < 2 or not isinstance(facts[-1], perennial.AttemptEnded):
                return None
            return True if isinstance(facts[-1].end, perennial.AttemptCompleted) else None

        await wait_until(stamp_done, bound=RECOVERY_BOUND, what='the retried stamp step completed')
        # The first read can have the second attempt of stamp while it runs.
        attempts['stamp'] = await inv.attempts(app, task_runs[('stamp', ENTRY)])

        for name, facts in attempts.items():
            for attempt in facts:
                # guarantee: E16p
                assert isinstance(attempt, perennial.AttemptEnded), (name, attempt)
                assert isinstance(attempt.worker, perennial.WorkerId), (name, attempt)
                assert attempt.began_at is not None and attempt.claimed_at <= attempt.began_at <= attempt.end.ended_at, (
                    name, attempt
                )
        step_outcomes = {
            'compute_fee': 'COMPLETED Fee', 'quote_fx': 'COMPLETED FxQuote', 'check_limits': 'FEE_SERVICE_BUSY',
            'sign': 'ATTEMPT_LOST_WITH_WORKER', 'stamp': 'COMPLETED Stamped',
        }
        for number, name in zip(inline_numbers, INLINE_DEFINITIONS, strict=True):
            found_step = await app.step(run, number, definitions[name])
            assert isinstance(found_step, perennial.Found), (name, found_step)
            assert lp.describe(found_step.value.outcome) == step_outcomes[name], (name, found_step.value.outcome)

        fee = attempts['compute_fee']
        assert len(fee) == 3, fee
        check_attempt_end(fee[0], 'FEE_SERVICE_BUSY', 'compute_fee 1')
        check_attempt_end(fee[1], 'FEE_SERVICE_BUSY', 'compute_fee 2')
        check_attempt_end(fee[2], None, 'compute_fee 3')
        fx = attempts['quote_fx']
        assert len(fx) == 2, fx
        check_attempt_end(fx[0], 'FX_QUOTE_BUSY', 'quote_fx 1')
        check_attempt_end(fx[1], None, 'quote_fx 2')
        assert fx[0].claimed_at != fx[1].claimed_at, (
            f'the retry of quote_fx is longer than the linger window: the second attempt is a later wake-up: {fx}'
        )
        fx_events = await inv.history(app, run)
        fx_wake_ups = inv.events_of(fx_events, perennial.WakeUpEndedEvent)
        assert any(
            event.ended_how is perennial.WakeUpEndCode.RE_ARMED
            and fx[0].end.ended_at <= event.ended_at <= fx[1].claimed_at
            for event in fx_wake_ups
        ), f'quote_fx first wake-up did not end RE_ARMED between its two attempts: {fx_wake_ups}'
        limits = attempts['check_limits']
        assert len(limits) == 2, limits
        check_attempt_end(limits[0], 'FEE_SERVICE_BUSY', 'check_limits 1')
        check_attempt_end(limits[1], 'FEE_SERVICE_BUSY', 'check_limits 2')
        limits_step = await app.step(run, inline_numbers[2], prog.check_limits)
        assert isinstance(limits_step, perennial.Found), limits_step
        assert limits_step.value.outcome == lp.FeeServiceBusy(entry_id=ENTRY), limits_step.value.outcome

        sign = attempts['sign']
        assert len(sign) == 1 and isinstance(sign[0], perennial.AttemptEnded), sign
        sign_end = sign[0].end
        assert isinstance(sign_end, perennial.AttemptEndedByEngine), sign
        assert sign_end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER and sign_end.ended_by is perennial.EndedBy.RECOVERY, sign
        assert sign[0].worker == id_w1, sign
        lost_stamps = inv.check_lost_then_retried(attempts['stamp'], worker=id_w2, subject='stamp')
        assert lost_stamps == 1, attempts['stamp']
        expected_end_facts = {
            'compute_fee': [BODY_ENDED, BODY_ENDED, BODY_ENDED], 'quote_fx': [BODY_ENDED, BODY_ENDED],
            'check_limits': [BODY_ENDED, BODY_ENDED], 'sign': [LOST_WITH_WORKER], 'stamp': [LOST_WITH_WORKER, BODY_ENDED],
        }
        # guarantee: D11p
        assert {name: [end_facts(attempt) for attempt in facts] for name, facts in attempts.items()} == expected_end_facts, (
            f'the attempts do not say how they ended: {attempts}'
        )

        inv.check_effects_once(scenario.url, {'fee': {ENTRY}, 'fx': {ENTRY}, 'stamp': {ENTRY}})
        expected_inline_starts = {
            ('compute_fee', ENTRY): 3, ('quote_fx', ENTRY): 2, ('check_limits', ENTRY): 2,
            ('sign', ENTRY): 1, ('stamp', ENTRY): 2,
        }
        for body, count in expected_inline_starts.items():
            starts = ledger.body_starts(scenario.url, body[0])
            assert len(starts) == count, f'{body}: {len(starts)} starts, expected {count}: {starts}'
        for body in ('compute_fee', 'quote_fx', 'check_limits', 'stamp'):
            inv.check_tokens_grow(scenario.url, body)
        for body in ('compute_fee', 'quote_fx', 'check_limits', 'stamp'):
            # guarantee: D10p
            assert inv.check_operation_key_stable(scenario.url, body, ENTRY), body
        # compute_fee and quote_fx apply the effects `fee` and `fx` (the program's names).
        await check_attempts_match_ledger(app, scenario.url, task_runs, {'compute_fee': 'fee', 'quote_fx': 'fx'})

        # The two kills each ended one wake-up of the run, with WORKER_LOST on the killed worker and valid times.
        events = await inv.history(app, run)
        loss_events = [
            e for e in inv.events_of(events, perennial.WakeUpEndedEvent)
            if e.ended_how in inv.WAKE_UP_LOSS_CODES
        ]
        assert all(e.ended_how is perennial.WakeUpEndCode.WORKER_LOST for e in loss_events), loss_events
        assert sum(e.worker == id_w1 for e in loss_events) == 1, loss_events
        assert sum(e.worker == id_w2 for e in loss_events) == 1, loss_events
        assert all(e.began_at <= e.ended_at for e in loss_events), loss_events


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', DB_PART_MODE_PARAMS)
async def test_dur_02_database_steps_survive_a_worker_kill_in_the_open_transaction(
    scenario: Scenario, mode: Mode
) -> None:
    """Part two of DUR-02: the database steps and the kill inside the open transaction of
    post_entry. The inline retry part is test_dur_02_inline_steps_follow_their_retry_policies_through_two_worker_kills."""
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    locator = LOCATOR.format(mode=mode.value)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP):
        ledger.open_gate(scenario.url, gate)
    w1 = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        id_w1 = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def post_entry_open_or_ended() -> str | None:
            if ledger.body_starts(scenario.url, lp.POST_ENTRY_OPEN):
                return 'open'
            end = await app.wait(run, max_wait=timedelta(0))
            if isinstance(end, perennial.StillOpen):
                return None
            return f'the run ended before post_entry opened its transaction: {end}'

        seen = await wait_until(
            post_entry_open_or_ended, bound=RECOVERY_BOUND, what='post_entry holding its transaction open'
        )
        assert seen == 'open', seen
        open_starts = ledger.body_starts(scenario.url, lp.POST_ENTRY_OPEN)
        assert len(open_starts) == 1, open_starts
        _w2, pids_w1 = await kill_and_replace(scenario, app, w1, locator, 'w2')
        assert open_starts[0].pid in pids_w1
        # guarantee: D02p
        assert lp.ledger_rows(scenario.url) == [], 'the killed transaction left a row'
        ledger.open_gate(scenario.url, lp.GATE_POST_ENTRY)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert isinstance(end, perennial.Completed), f'{end}: {await describe_run(app, run)}'
        assert end.value.entry == 'COMPLETED EntryPosted', end.value
        assert end.value.reject == 'ENTRY_REJECTED', end.value
        assert end.value.bad == 'UNHANDLED_EXCEPTION', end.value
        assert end == perennial.Completed(DB_PART_POSTED), end
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)

        db_numbers = await step_numbers_of_kind(app, run, perennial.StepKind.DATABASE_STEP)
        assert len(db_numbers) == 4, db_numbers
        db_definitions = {
            'post_entry': prog.post_entry, 'reject_entry': prog.reject_entry, 'flaky_entry': prog.flaky_entry,
            'bad_entry': prog.bad_entry,
        }
        attempts: dict[str, tuple[Any, ...]] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        db_runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for number, (name, definition) in zip(db_numbers, db_definitions.items(), strict=True):
            made = await inv.step_run_id(app, run, number, definition)
            assert made is not None, f'step {number} ({name}) made no run'
            ref = perennial.TaskRunRef.of_id(made)
            db_runs[name] = ref
            attempts[name] = await inv.attempts(app, ref)
        post = attempts['post_entry']
        assert len(post) == 1, f'a lost database step consumes no attempt: {post}'
        check_attempt_end(post[0], None, 'post_entry')
        reject = attempts['reject_entry']
        assert len(reject) == 1, reject
        check_attempt_end(reject[0], 'ENTRY_REJECTED', 'reject_entry')
        flaky = attempts['flaky_entry']
        assert len(flaky) == 2, flaky
        check_attempt_end(flaky[0], 'FLAKY_ENTRY', 'flaky_entry 1')
        check_attempt_end(flaky[1], None, 'flaky_entry 2')
        bad = attempts['bad_entry']
        assert len(bad) == 1 and isinstance(bad[0], perennial.AttemptEnded), bad
        assert isinstance(bad[0].end, perennial.AttemptEndedByEngine), bad
        assert bad[0].end.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION, bad
        numbers = {name: [attempt.number for attempt in facts] for name, facts in attempts.items()}
        # guarantee: D11p
        assert numbers == {'post_entry': [1], 'reject_entry': [1], 'flaky_entry': [1, 2], 'bad_entry': [1]}, numbers
        for name, facts in attempts.items():
            inv.check_attempt_sequence(facts, subject=name)
            for attempt in facts:
                assert isinstance(attempt, perennial.AttemptEnded), (name, attempt)
                assert isinstance(attempt.worker, perennial.WorkerId), (name, attempt)
                assert attempt.began_at is not None and attempt.claimed_at <= attempt.began_at <= attempt.end.ended_at, (
                    name, attempt
                )
        db_outcomes = {
            'post_entry': 'COMPLETED EntryPosted', 'reject_entry': 'ENTRY_REJECTED',
            'flaky_entry': 'COMPLETED EntryFlaked', 'bad_entry': 'UNHANDLED_EXCEPTION',
        }
        for number, name in zip(db_numbers, db_definitions, strict=True):
            found_step = await app.step(run, number, db_definitions[name])
            assert isinstance(found_step, perennial.Found), (name, found_step)
            assert lp.describe(found_step.value.outcome) == db_outcomes[name], (name, found_step.value.outcome)

        rows = lp.ledger_rows(scenario.url)
        assert rows == EXPECTED_ROWS, rows
        assert lp.db_step_starts(scenario.url) == EXPECTED_DB_STEP_STARTS, lp.db_step_starts(scenario.url)
        inv.check_effects_once(scenario.url, DB_PART_EFFECTS)
        inv.check_body_starts(scenario.url, DB_PART_BODY_STARTS)
        reconcile_runs = await inv.every_workflow_run(app, prog.reconcile)
        assert len(reconcile_runs) == 1, reconcile_runs
        reconcile_run = reconcile_runs[0].run_id
        assert isinstance(reconcile_run, perennial.WorkflowRunId), reconcile_runs
        reconcile = prog.reconcile.ref(reconcile_run)
        reconciled = perennial.Completed(lp.Reconciled(entry_id=ENTRY))
        await inv.check_workflow_end(app, reconcile, perennial.RunEndKind.COMPLETED, reconciled)
        await inv.check_origin(app, reconcile, perennial.SentByRun(run_id=run.id, step=db_numbers[0]))
        await inv.check_origin(app, run, perennial.SentByCaller())
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end), (reconcile, reconciled)])
        lost_wake_ups = await inv.check_lost_wake_ups(app, run, id_w1, require_loss=True)
        assert lost_wake_ups == 1, f'the kill lost {lost_wake_ups} wake-ups of the run, expected 1'
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', RETRY_MODE_PARAMS)
async def test_dur_02_repro_inline_and_database_step_retries_follow_the_task_policy(scenario: Scenario, mode: Mode) -> None:
    """Smallest reproduction of the ignored retry policy of inline and database steps: no kill. compute_fee fails twice with its declared error under a policy of
    three attempts and must complete on the third; flaky_entry must complete on its second attempt."""
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    worker = scenario.workers.start(LOCATOR.format(mode=mode.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=RECOVERY_BOUND)
        assert isinstance(end, perennial.Completed), end
        assert end.value.fee == 'COMPLETED Fee', end.value
        assert end.value.flaky == 'COMPLETED EntryFlaked', end.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_02_repro_database_step_starts_a_workflow_in_its_transaction(scenario: Scenario) -> None:
    """Regression test of a start in a database step transaction (`tx.after_commit.start` once raised PerennialDefect "the answer of
    a held call carries no pre-assigned run id"): no kill. post_entry sends a task and starts reconcile in its step
    transaction and must complete; exactly one reconcile run must exist afterwards."""
    prog = lp.program(Mode.SHARED_ASYNC)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    worker = scenario.workers.start(LOCATOR.format(mode='shared_async'), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=RECOVERY_BOUND)
        assert isinstance(end, perennial.Completed), end
        assert end.value.entry == 'COMPLETED EntryPosted', end.value


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_02_the_state_of_a_step_task_run_names_the_wake_up_it_ran_in(scenario: Scenario, mode: Mode) -> None:
    """`app.state` of the task run of an inline step reads `InlineStepRun`, of a database step `DatabaseStepRun`: a step
    task run runs inside a wake-up of its workflow run and has no queue. The core once answered both with one wire
    form, `not_queued`, and the state read raised `PerennialDefect` for each of them. No kill."""
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    worker = scenario.workers.start(LOCATOR.format(mode=mode.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, perennial.Started), started
        run = started.run
        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert isinstance(end, perennial.Completed), end

        steps_of_kind = (
            (perennial.StepKind.INLINE_TASK, (prog.compute_fee, prog.quote_fx, prog.check_limits, prog.sign, prog.stamp)),
            (perennial.StepKind.DATABASE_STEP, (prog.post_entry, prog.reject_entry, prog.flaky_entry, prog.bad_entry)),
        )
        expected_queue: dict[perennial.StepKind, perennial.TaskRunQueue] = {
            perennial.StepKind.INLINE_TASK: perennial.InlineStepRun(),
            perennial.StepKind.DATABASE_STEP: perennial.DatabaseStepRun(),
        }
        for kind, definitions in steps_of_kind:
            numbers = await step_numbers_of_kind(app, run, kind)
            assert len(numbers) == len(definitions), (kind, numbers)
            for number, definition in zip(numbers, definitions, strict=True):
                made = await inv.step_run_id(app, run, number, definition)
                assert made is not None, f'step {number} ({kind}) made no run'
                state = await app.state(perennial.TaskRunRef.of_id(made))
                assert isinstance(state, perennial.Found), f'step {number} ({kind}): {state}'
                # guarantee: D02p
                assert state.value.queue == expected_queue[kind], f'step {number} ({kind}): {state.value}'
                assert isinstance(state.value.state, perennial.RunEnded), f'step {number} ({kind}): {state.value}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_02_an_inline_attempt_runs_on_the_seat_of_its_wake_up_and_records_how_it_ended(
    scenario: Scenario, mode: Mode
) -> None:
    """The inline step seal stands at its gate. Its child process is killed while the worker lives; the retry runs in a
    later wake-up. Each attempt names the wake-up that it ran in, and the lost one how its process ended."""
    prog = lp.program(mode)
    worker = scenario.workers.start(LOCATOR.format(mode=mode.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        run = await start_workflow(app, prog.seal_entry, lp.PostingRef(entry_id=ENTRY))
        first = await wait_for_body(app, run, scenario.url, 'seal', count=1, what='seal standing at its gate')

        # The wake-up keeps its seat for the inline body, for longer than it waits on its seat for a queued step.
        await pass_database_time(app, lp.LINGER + timedelta(seconds=1), 'the inline body standing past the linger time')
        ended_at_the_gate = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        # guarantee: D06p
        assert ended_at_the_gate == [], f'the wake-up ended while its inline body stands: {ended_at_the_gate}'

        kill_child(worker, first[0].pid)
        await wait_for_body(app, run, scenario.url, 'seal', count=2, what='the retry of seal')
        ledger.open_gate(scenario.url, lp.GATE_SEAL)
        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == perennial.Completed(lp.Sealed(entry_id=ENTRY)), f'{end}: {await describe_run(app, run)}'
        assert worker.alive(), 'the worker died with its child process'

        # Each start of the inline body follows the row that its wake-up wrote right before it, from the same process.
        rows = ledger.body_starts(scenario.url)
        seal_rows = [index for index, row in enumerate(rows) if row.body == 'seal']
        assert [rows[index].attempt for index in seal_rows] == [1, 2], rows
        for index in seal_rows:
            # guarantee: D06p
            assert index > 0 and (rows[index - 1].body, rows[index - 1].pid) == (lp.SEAL_WAKE_UP, rows[index].pid), (
                f'the inline body did not run in the process of its wake-up: {rows}'
            )

        [step_number] = await step_numbers_of_kind(app, run, perennial.StepKind.INLINE_TASK)
        made = await inv.step_run_id(app, run, step_number, prog.seal)
        assert made is not None, 'seal made no run'
        attempts = await inv.attempts(app, prog.seal.ref(made))
        # The worker lived on, so both attempts ran on it; the retry ran in another process, after the loss was written.
        inv.check_tokens_grow(scenario.url, 'seal', attempts_by_key={ENTRY: attempts})
        assert len(attempts) == 2, attempts
        lost, completed = attempts
        wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
        around = {attempt.number: wake_ups_around(attempt, wake_ups) for attempt in attempts}
        # guarantee: D06p
        assert [[w.worker for w in around[number]] for number in (1, 2)] == [[worker_id], [worker_id]], (around, wake_ups)
        assert lost.worker == completed.worker == worker_id, attempts
        assert isinstance(completed, perennial.AttemptEnded) and completed.end.ended_at <= around[2][0].ended_at, (completed, around)
        # guarantee: D11p
        assert attempt_generations(scenario.url, prog.seal.ref(made)) == {
            1: around[1][0].generation, 2: around[2][0].generation,
        }, f'an attempt names another wake-up than its own: {wake_ups}'

        # The child process died with seal alone in it, and had run nothing before: seal crashed it.
        crashed = (
            perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, perennial.ChildProcessExitKind.OS_SIGNAL, int(signal.SIGKILL),
        )
        # guarantee: D11p
        assert (end_facts(lost), end_facts(completed)) == (crashed, BODY_ENDED), attempts
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', DB_PART_MODE_PARAMS)
async def test_dur_02_a_database_step_whose_connection_breaks_runs_again_in_the_next_wake_up_of_the_same_worker(
    scenario: Scenario, mode: Mode
) -> None:
    """The server ends the session of an open step transaction while the worker lives. In one transfer the error meets the
    next statement of the body; in the other the body returns, and it meets the write of the step's end."""
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    worker = scenario.workers.start(LOCATOR.format(mode=mode.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        expected_rows: list[tuple[str, str, int]] = []
        for credit in lp.CreditRow:
            transfer_id = credit.value
            run = await start_workflow(app, prog.book_transfer, lp.TransferIn(transfer_id=transfer_id, credit=credit))
            first = await transfer_tries(scenario.url, transfer_id, 1)
            assert len(first) == 1, f'{transfer_id}: the step body did not open its transaction: {first}'
            backend_pid = await wait_db_step_backend(scenario.url, bound=STEP_BOUND)
            await end_session(scenario.url, backend_pid)
            assert sorted(lp.ledger_rows(scenario.url)) == sorted(expected_rows), 'the broken transaction left a row'
            ledger.open_gate(scenario.url, lp.transfer_gate(transfer_id))

            both = await transfer_tries(scenario.url, transfer_id, 2)
            # guarantee: O11p
            assert [s.attempt for s in both] == [1, 2], f'{transfer_id}: the next wake-up did not run the step again: {both}'
            end = await wait_for_end(app, run, bound=STEP_BOUND)
            # guarantee: O11p
            assert end == perennial.Completed(lp.Transferred(transfer_id=transfer_id)), f'{end}: {await describe_run(app, run)}'
            expected_rows += [(transfer_id, 'credit', 2), (transfer_id, 'debit', 2)]
            # guarantee: O11p
            assert sorted(lp.ledger_rows(scenario.url)) == sorted(expected_rows), lp.ledger_rows(scenario.url)

            # The worker is the same process, and the child process of the broken try is still its child.
            assert worker.alive() and await live_worker_id(app, worker.pid) == worker_id
            assert {s.pid for s in both} <= pids_of(worker), (both, pids_of(worker))
            wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
            assert [w.worker for w in wake_ups] == [worker_id, worker_id], wake_ups
            assert wake_ups[1].began_at <= both[1].started_at <= wake_ups[1].ended_at, (both, wake_ups)

            # The broken try used no attempt; the one attempt is of the second wake-up.
            made = await inv.step_run_id(app, run, 1, prog.transfer)
            assert made is not None, f'{transfer_id}: the step made no run'
            step_run = perennial.TaskRunRef.of_id(made)
            attempts = await inv.attempts(app, step_run)
            assert [(a.number, end_facts(a)) for a in attempts] == [(1, BODY_ENDED)], attempts
            # guarantee: D11p
            assert attempt_generations(scenario.url, step_run) == {1: wake_ups[1].generation}, (
                f'an attempt names another wake-up than its own: {wake_ups}'
            )
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('lost', [pytest.param(1, id='one'), pytest.param(WAKE_UP_CRASH_LIMIT, id='as_many_as_the_crash_limit')])
async def test_dur_02_a_connection_that_breaks_while_a_step_end_is_written_costs_only_that_wake_up(
    scenario: Scenario, lost: int
) -> None:
    """The write of the step's end waits for a lock that the test holds; then the server ends its session, `lost` times in
    a row. Each next wake-up runs the step again. No lost connection counts as a crash of the run, and the child process
    of the broken wake-ups lives on, with every other run that it hosts."""
    prog = lp.program(Mode.SHARED_ASYNC)
    lp.install_rows(scenario.url)
    worker = scenario.workers.start(LOCATOR.format(mode=Mode.SHARED_ASYNC.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        credit = lp.CreditRow.BEFORE_THE_GATE
        run = await start_workflow(app, prog.book_transfer, lp.TransferIn(transfer_id=credit.value, credit=credit))
        first = await transfer_tries(scenario.url, credit.value, 1)
        assert len(first) == 1, f'the step body did not open its transaction: {first}'
        with held_writes(scenario.url, 'perennial_task_run_ends') as holder_pid:
            ledger.open_gate(scenario.url, lp.transfer_gate(credit.value))
            for _ in range(lost):
                await end_waiting_session(scenario.url, statement='perennial_end_task_run_batch', behind=holder_pid)

        tries = await transfer_tries(scenario.url, credit.value, lost + 1)
        # guarantee: O11p
        assert [start.attempt for start in tries] == list(range(1, lost + 2)), (
            f'the next wake-up did not run the step again: {tries}; {await describe_run(app, run)}'
        )
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert end == perennial.Completed(lp.Transferred(transfer_id=credit.value)), f'{end}: {await describe_run(app, run)}'
        wake_ups = inv.check_wake_ups_serial(await inv.history(app, run))
        # guarantee: O11p
        assert [w.exit_kind for w in wake_ups] == [None] * (lost + 1), f'a lost connection ended a child process: {wake_ups}'
        assert {start.pid for start in tries} == {first[0].pid}, f'the tries ran in more than one process: {tries}'
        await inv.check_no_stuck_run(app)
