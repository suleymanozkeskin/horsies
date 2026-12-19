# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-02 (durable): ledger posting through inline steps and database steps, with a worker killed inside an
inline step without retry, inside an inline step that retries a loss, and inside an open database-step transaction."""

from __future__ import annotations

from typing import Any, Final

import pytest

import horsies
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
from tests.e2e.scenarios.programs import ledger_posting as lp
from tests.e2e.scenarios.programs.common import Mode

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
    app: horsies.AsyncHorsies, run: Any, url: str, body: str, *, count: int, what: str
) -> list[ledger.BodyStart]:
    async def read() -> list[ledger.BodyStart] | None:
        starts = ledger.body_starts(url, body)
        return starts if len(starts) >= count else None

    try:
        return await wait_until(read, bound=RECOVERY_BOUND, what=what)
    except AssertionError as missing:
        raise AssertionError(f'{missing}; {await describe_run(app, run)}; db step starts {lp.db_step_starts(url)}') from missing


async def kill_and_replace(
    scenario: Scenario, app: horsies.AsyncHorsies, victim: WorkerProcess, locator: str, name: str
) -> tuple[WorkerProcess, set[int]]:
    """SIGKILL the worker tree of `victim`, start a fresh worker, and wait until it is live. Gives the new worker and
    the pids of the killed tree."""
    pids = {p.pid for p in victim.descendants()} | {victim.pid}
    victim.kill_tree()
    replacement = scenario.workers.start(locator, name=name)
    await live_worker_id(app, replacement.pid)
    return replacement, pids


def check_attempt_end(attempt: Any, expected_code: str | None, subject: str) -> None:
    """One attempt that the body ended with a declared error (`expected_code` is its code) or completed (None)."""
    assert isinstance(attempt, horsies.AttemptEnded), f'{subject}: {attempt}'
    if expected_code is None:
        assert isinstance(attempt.end, horsies.AttemptCompleted), f'{subject}: {attempt}'
        return
    assert isinstance(attempt.end, horsies.AttemptFailed), f'{subject}: {attempt}'
    assert attempt.end.error.code == expected_code, f'{subject}: {attempt}'


BUG_TX_START: Final = (
    'BUG: tx.start in a database step raises HorsiesDefect "core fact missing: the answer of a held call carries no '
    'pre-assigned run id" (clients/python/horsies/core/wire_sends.py decode_start_in_caller_reply).'
)
BUG_THREAD_ATTEMPT_FACTS: Final = (
    'BUG: the blocking inline step body of the shared thread seat reads attempt 1, max_attempts 1, fencing token 1 and no '
    'worker on every attempt (clients/python/bridge/src/attempt.rs meta_from_fence, CallOrigin::InlineStep arm): the '
    'retries run, but the body cannot count them. Rust bridge package.'
)
RETRY_REPRO_MODE_PARAMS: Final = [
    pytest.param(mode, id=mode.value, marks=pytest.mark.xfail(strict=True, reason=BUG_THREAD_ATTEMPT_FACTS))
    if mode is Mode.SHARED_THREAD
    else pytest.param(mode, id=mode.value)
    for mode in Mode
]
XFAIL_TX_START: Final = pytest.mark.xfail(strict=True, reason=BUG_TX_START)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
@XFAIL_TX_START
async def test_dur_02_ledger_posting_through_inline_and_database_steps_survives_three_kills(
    scenario: Scenario, mode: Mode
) -> None:
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    locator = LOCATOR.format(mode=mode.value)
    w1 = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        id_w1 = await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, horsies.Started), started
        run = started.run

        # Kill 1: inside the inline step `sign` (no retry).
        sign_starts = await wait_for_body(app, run, scenario.url, 'sign', count=1, what='sign standing at its gate')
        w2, pids_w1 = await kill_and_replace(scenario, app, w1, locator, 'w2')
        assert sign_starts[0].pid in pids_w1
        id_w2 = await live_worker_id(app, w2.pid)
        ledger.open_gate(scenario.url, lp.GATE_SIGN)  # no effect: the attempt of sign is gone

        # Kill 2: inside the inline step `stamp` (retry on a loss).
        stamp_starts = await wait_for_body(app, run, scenario.url, 'stamp', count=1, what='stamp standing at its gate')
        w3, pids_w2 = await kill_and_replace(scenario, app, w2, locator, 'w3')
        assert stamp_starts[0].pid in pids_w2
        id_w3 = await live_worker_id(app, w3.pid)
        ledger.open_gate(scenario.url, lp.GATE_STAMP)

        # Kill 3: inside the open transaction of the database step `post_entry`.
        open_starts = await wait_for_body(app, run, scenario.url, lp.POST_ENTRY_OPEN, count=1, what='post_entry with its transaction open')
        w4, pids_w3 = await kill_and_replace(scenario, app, w3, locator, 'w4')
        assert open_starts[0].pid in pids_w3
        assert lp.ledger_rows(scenario.url) == [], 'the killed transaction left a row'
        ledger.open_gate(scenario.url, lp.GATE_POST_ENTRY)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert end == horsies.Completed(EXPECTED_POSTED), end
        await inv.check_workflow_end(app, run, horsies.RunEndKind.COMPLETED, end)

        # The step runs: five inline steps and four database steps, in the order of the program.
        inline_numbers = await step_numbers_of_kind(app, run, horsies.StepKind.INLINE_TASK)
        db_numbers = await step_numbers_of_kind(app, run, horsies.StepKind.DATABASE_STEP)
        assert len(inline_numbers) == 5 and len(db_numbers) == 4, (inline_numbers, db_numbers)
        inline_definitions = {
            'compute_fee': prog.compute_fee, 'quote_fx': prog.quote_fx, 'check_limits': prog.check_limits,
            'sign': prog.sign, 'stamp': prog.stamp,
        }
        db_definitions = {
            'post_entry': prog.post_entry, 'reject_entry': prog.reject_entry, 'flaky_entry': prog.flaky_entry,
            'bad_entry': prog.bad_entry,
        }
        attempts: dict[str, tuple[Any, ...]] = {}
        task_runs: dict[tuple[str, str], Any] = {}
        for numbers, definitions in ((inline_numbers, inline_definitions), (db_numbers, db_definitions)):
            for number, (name, definition) in zip(numbers, definitions.items(), strict=True):
                made = await inv.step_run_id(app, run, number, definition)
                assert made is not None, f'step {number} ({name}) made no run'
                ref = horsies.TaskRunRef.of_id(made)
                task_runs[(name, ENTRY)] = ref
                attempts[name] = await inv.attempts(app, ref)

        # effects_once, bodies_bounded, no_overlap (inline steps and the queued notify and reconcile steps).
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)
        assert lp.db_step_starts(scenario.url) == EXPECTED_DB_STEP_STARTS
        assert lp.ledger_rows(scenario.url) == EXPECTED_ROWS, lp.ledger_rows(scenario.url)
        for body in ('compute_fee', 'quote_fx', 'check_limits', 'stamp'):
            inv.check_tokens_grow(scenario.url, body)

        # history_matches_effects: the attempts of each inline step against the ledger.
        await check_attempts_match_ledger(
            app, scenario.url, {key: ref for key, ref in task_runs.items() if key[0] in inline_definitions}
        )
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
        limits = attempts['check_limits']
        assert len(limits) == 2, limits
        check_attempt_end(limits[0], 'FEE_SERVICE_BUSY', 'check_limits 1')
        check_attempt_end(limits[1], 'FEE_SERVICE_BUSY', 'check_limits 2')
        limits_step = await app.step(run, inline_numbers[2], prog.check_limits)
        assert isinstance(limits_step, horsies.Found), limits_step
        assert limits_step.value.outcome == lp.FeeServiceBusy(entry_id=ENTRY), limits_step.value.outcome

        # crash_traceable: sign lost on w1; stamp lost once on w2 and completed; post_entry consumed no attempt.
        sign = attempts['sign']
        assert len(sign) == 1 and isinstance(sign[0], horsies.AttemptEnded), sign
        sign_end = sign[0].end
        assert isinstance(sign_end, horsies.AttemptEndedByHorsies), sign
        assert sign_end.code is horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER and sign_end.ended_by is horsies.EndedBy.RECOVERY, sign
        assert sign[0].worker == id_w1, sign
        lost_stamps = inv.check_lost_then_retried(attempts['stamp'], worker=id_w2, subject='stamp')
        assert lost_stamps == 1, attempts['stamp']
        post = attempts['post_entry']
        assert len(post) == 1, f'a lost database step consumes no attempt: {post}'
        check_attempt_end(post[0], None, 'post_entry')

        # The database steps: declared error, retry on a declared error, unhandled exception.
        reject = attempts['reject_entry']
        assert len(reject) == 1, reject
        check_attempt_end(reject[0], 'ENTRY_REJECTED', 'reject_entry')
        flaky = attempts['flaky_entry']
        assert len(flaky) == 2, flaky
        check_attempt_end(flaky[0], 'FLAKY_ENTRY', 'flaky_entry 1')
        check_attempt_end(flaky[1], None, 'flaky_entry 2')
        bad = attempts['bad_entry']
        assert len(bad) == 1 and isinstance(bad[0], horsies.AttemptEnded), bad
        assert isinstance(bad[0].end, horsies.AttemptEndedByHorsies), bad
        assert bad[0].end.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, bad

        # The wake-ups that a kill ended name the killed worker and only it.
        killed = {id_w1, id_w2, id_w3}
        for event in inv.events_of(await inv.history(app, run), horsies.WakeUpEndedEvent):
            if event.ended_how is horsies.WakeUpEndCode.WORKER_LOST:
                assert event.worker in killed, f'wake-up lost on {event.worker}, the killed workers are {killed}'

        # The run that the committed transaction of post_entry started: exactly one, completed.
        reconcile_runs = await app.ops.list_runs(horsies.RunFilter.workflow_runs(workflow=prog.reconcile), page_size=inv.PAGE_SIZE)
        assert isinstance(reconcile_runs, horsies.Found), reconcile_runs
        assert len(reconcile_runs.value.items) == 1, reconcile_runs.value.items
        reconcile = prog.reconcile.ref(reconcile_runs.value.items[0].run)
        reconciled = horsies.Completed(lp.Reconciled(entry_id=ENTRY))
        await inv.check_workflow_end(app, reconcile, horsies.RunEndKind.COMPLETED, reconciled)
        await inv.check_origin(app, reconcile, horsies.SentByRun(run=run.id, step=db_numbers[0]))
        await inv.check_origin(app, run, horsies.SentByCaller())
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end), (reconcile, reconciled)])
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', RETRY_REPRO_MODE_PARAMS)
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
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=RECOVERY_BOUND)
        assert isinstance(end, horsies.Completed), end
        assert end.value.fee == 'COMPLETED Fee', end.value
        assert end.value.flaky == 'COMPLETED EntryFlaked', end.value


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, reason=BUG_TX_START)
async def test_dur_02_repro_database_step_starts_a_workflow_in_its_transaction(scenario: Scenario) -> None:
    """Smallest reproduction of BUG_TX_START: no kill. post_entry sends a task and starts reconcile in its step
    transaction and must complete; exactly one reconcile run must exist afterwards."""
    prog = lp.program(Mode.SHARED_ASYNC)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    worker = scenario.workers.start(LOCATOR.format(mode='shared_async'), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=RECOVERY_BOUND)
        assert isinstance(end, horsies.Completed), end
        assert end.value.entry == 'COMPLETED EntryPosted', end.value


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_02_the_state_of_a_step_task_run_names_the_wake_up_it_ran_in(scenario: Scenario, mode: Mode) -> None:
    """`app.state` of the task run of an inline step reads `InlineStepRun`, of a database step `DatabaseStepRun`: a step
    task run runs inside a wake-up of its workflow run and has no queue. The core once answered both with one wire
    form, `not_queued`, and the state read raised `HorsiesDefect` for each of them. No kill."""
    prog = lp.program(mode)
    lp.install_rows(scenario.url)
    for gate in (lp.GATE_SIGN, lp.GATE_STAMP, lp.GATE_POST_ENTRY):
        ledger.open_gate(scenario.url, gate)
    worker = scenario.workers.start(LOCATOR.format(mode=mode.value), name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.post_ledger, lp.PostingRef(entry_id=ENTRY)))
        assert isinstance(started, horsies.Started), started
        run = started.run
        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert isinstance(end, horsies.Completed), end

        steps_of_kind = (
            (horsies.StepKind.INLINE_TASK, (prog.compute_fee, prog.quote_fx, prog.check_limits, prog.sign, prog.stamp)),
            (horsies.StepKind.DATABASE_STEP, (prog.post_entry, prog.reject_entry, prog.flaky_entry, prog.bad_entry)),
        )
        expected_queue: dict[horsies.StepKind, horsies.TaskRunQueue] = {
            horsies.StepKind.INLINE_TASK: horsies.InlineStepRun(),
            horsies.StepKind.DATABASE_STEP: horsies.DatabaseStepRun(),
        }
        for kind, definitions in steps_of_kind:
            numbers = await step_numbers_of_kind(app, run, kind)
            assert len(numbers) == len(definitions), (kind, numbers)
            for number, definition in zip(numbers, definitions, strict=True):
                made = await inv.step_run_id(app, run, number, definition)
                assert made is not None, f'step {number} ({kind}) made no run'
                state = await app.state(horsies.TaskRunRef.of_id(made))
                assert isinstance(state, horsies.Found), f'step {number} ({kind}): {state}'
                assert state.value.queue == expected_queue[kind], f'step {number} ({kind}): {state.value}'
                assert isinstance(state.value.state, horsies.RunEnded), f'step {number} ({kind}): {state.value}'
