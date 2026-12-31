"""Scenario FLT-04, a late end that the worker itself sends: it lost the answer to the commit of an end, so it sends the
end again, and the retry already runs on another worker."""

from __future__ import annotations

from typing import Final

import pytest

import perennial
from perennial._runs import WORKER_EXIT_CODE_NUMBERS, WorkerExitCode
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.claim_writes import attempt_claim, find_attempt_claim
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import STEP_BOUND, wait_for_end
from tests.e2e.scenarios.mix import send_task, wait_body_starts
from tests.e2e.scenarios.programs import queue_claims as qc
from tests.e2e.scenarios.worker_outage import CommitAnswer, WorkerOutage

PATIENT_APP: Final = 'tests.e2e.scenarios.programs.queue_claims:app_prefetch_two_patient'
"""Both workers have this timing, so neither stops itself nor declares the other dead in the outage of some seconds."""
END_FUNCTION: Final = 'perennial_end_task_run_batch'
"""The SQL function that a worker calls for the end of an attempt (core/store/src/broker/terminalization.rs)."""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_04_an_end_sent_again_after_a_lost_answer_does_not_touch_the_retry(scenario: Scenario) -> None:
    prog = qc.program()
    outage = WorkerOutage(scenario.url)
    first_end = outage.watch_commit(END_FUNCTION, CommitAnswer.LOST)
    try:
        w1 = scenario.workers.start(PATIENT_APP, name='w1', env={'DATABASE_URL': outage.url})
        async with open_app(prog.definitions, scenario.url) as app:
            w1_id = await live_worker_id(app, w1.pid)
            run = await send_task(app, prog.gated_retry, qc.ClaimIn(key='r'))
            await wait_body_starts(scenario.url, 'gated_retry', 'r', 1)
            w2 = scenario.workers.start(PATIENT_APP, name='w2')
            w2_id = await live_worker_id(app, w2.pid)

            # Attempt 1 fails. The database commits its end, and W1 loses the answer together with every connection.
            ledger.open_gate(scenario.url, qc.attempt_gate('r', 1))
            await first_end.wait(bound=STEP_BOUND)
            await wait_body_starts(scenario.url, 'gated_retry', 'r', 2)
            attempts = await inv.attempts(app, run)
            assert len(attempts) == 2, attempts
            first, second = attempts
            assert isinstance(first, perennial.AttemptEnded) and first.worker == w1_id, attempts
            assert isinstance(first.end, perennial.AttemptFailed), attempts
            assert isinstance(second, perennial.AttemptOpen) and second.worker == w2_id, attempts
            claim_of_w2 = attempt_claim(scenario.url, run)

            # W1 reaches the database again and sends the end once more. Attempt 2 stands at its gate on W2.
            second_end = outage.watch_commit(END_FUNCTION, CommitAnswer.FORWARDED)
            outage.end()
            await second_end.wait(bound=STEP_BOUND)
            # guarantee: C20
            # guarantee: E1
            assert await inv.attempts(app, run) == attempts, 'the end that W1 sent again changed an attempt'
            # guarantee: C20
            # guarantee: E1
            assert find_attempt_claim(scenario.url, run) == claim_of_w2, 'the end that W1 sent again took the claim of W2'

            ledger.open_gate(scenario.url, qc.attempt_gate('r', 2))
            assert await wait_for_end(app, run, bound=STEP_BOUND) == perennial.Completed(qc.Claimed(key='r'))
            first_at_end, second_at_end = await inv.attempts(app, run)
            assert first_at_end == first, first_at_end
            assert isinstance(second_at_end, perennial.AttemptEnded) and second_at_end.worker == w2_id, second_at_end
            assert isinstance(second_at_end.end, perennial.AttemptCompleted), second_at_end
            inv.check_effects_once(scenario.url, {'gated_retry': {'r'}})
            inv.check_body_starts(scenario.url, {('gated_retry', 'r'): 2})
            for worker in (w1, w2):
                worker_exit = worker.terminate()
                assert worker_exit == WORKER_EXIT_CODE_NUMBERS[WorkerExitCode.STOPPED], (worker_exit, worker.log_tail())
    finally:
        outage.close()
