# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario MIX-01: claims intake across the three seat kinds.

The durable function `intake` runs its wake-ups on shared async seats. It starts two queued steps and waits for both:
`scan_documents` runs alone in an isolated child process, `score_claim` runs on a thread seat (a `def` body) and does
not look at stop requests. When both end, the inline-free step `record` (a shared async task) writes the claim.
`blocker` is a shared async task whose first attempt blocks the shared event loop (the blocked-loop event).

Every body records its start in the ledger and the first apply of its effect under the claim id.
"""

from __future__ import annotations

import functools
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    facts_of,
    mixed_worker,
    worker_app,
)

SCAN_GATE: Final = 'scan'
SCORE_GATE: Final = 'score'
RECORD_GATE: Final = 'record'
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
"""The deadline of the definition: far above the scenario's run time. The deadline event starts its run with a shorter
deadline of its own."""
DOCUMENTS_PER_CLAIM: Final = 3
SCORE_OF_CLAIM: Final = 87


@dataclass(frozen=True)
class Claim:
    claim_id: str
    hold_record: bool
    """True: the step `record` stands at the gate `record` (a neighbour that holds its seat in the shared child)."""


@dataclass(frozen=True)
class ScanIn:
    claim_id: str


@dataclass(frozen=True)
class Scanned:
    claim_id: str
    documents: int


@dataclass(frozen=True)
class ScoreIn:
    claim_id: str


@dataclass(frozen=True)
class Scored:
    claim_id: str
    score: int


@dataclass(frozen=True)
class RecordIn:
    claim_id: str
    scanned: Scanned
    scored: Scored
    hold: bool


@dataclass(frozen=True)
class Recorded:
    claim_id: str
    documents: int
    score: int


@dataclass(frozen=True)
class BlockIn:
    claim_id: str
    seconds: float


@dataclass(frozen=True)
class Blocked:
    claim_id: str


@dataclass(frozen=True)
class Program:
    definitions: perennial.Definitions
    intake: perennial.DurableFunction[Claim, Recorded, None]
    scan_documents: perennial.Task[ScanIn, Scanned, None]
    score_claim: perennial.Task[ScoreIn, Scored, None]
    record: perennial.Task[RecordIn, Recorded, None]
    blocker: perennial.Task[BlockIn, Blocked, None]


@functools.cache
def program() -> Program:
    scan_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    score_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    record_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    block_retry = perennial.Retry.fixed(
        max_attempts=2, delay=RETRY_DELAY, on=(perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, *LOSS_CODES)
    )

    @perennial.task('mix01_scan_documents', execution=perennial.Execution.ISOLATED, timeout=GATED_BODY_TIMEOUT, retry=scan_retry)
    async def scan_documents(attempt: perennial.AsyncAttempt, value: ScanIn) -> perennial.TaskResult[Scanned]:
        await ledger.record_start_async('scan', value.claim_id, facts_of(attempt))
        closed = await ledger.wait_gate_async(SCAN_GATE)
        if closed is not None:
            raise RuntimeError(f'scan {value.claim_id}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('scan', value.claim_id, facts_of(attempt))
        return perennial.Ok(Scanned(claim_id=value.claim_id, documents=DOCUMENTS_PER_CLAIM))

    @perennial.task('mix01_score_claim', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=score_retry)
    def score_claim(attempt: perennial.Attempt, value: ScoreIn) -> perennial.TaskResult[Scored]:
        ledger.record_start('score', value.claim_id, facts_of(attempt))
        closed = ledger.wait_gate(SCORE_GATE)
        if closed is not None:
            raise RuntimeError(f'score {value.claim_id}: the gate {closed.gate} was never opened')
        ledger.apply_effect('score', value.claim_id, facts_of(attempt))
        return perennial.Ok(Scored(claim_id=value.claim_id, score=SCORE_OF_CLAIM))

    @perennial.task('mix01_record', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=record_retry)
    async def record(attempt: perennial.AsyncAttempt, value: RecordIn) -> perennial.TaskResult[Recorded]:
        await ledger.record_start_async('record', value.claim_id, facts_of(attempt))
        if value.hold:
            closed = await ledger.wait_gate_async(RECORD_GATE)
            if closed is not None:
                raise RuntimeError(f'record {value.claim_id}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async('record', value.claim_id, facts_of(attempt))
        return perennial.Ok(Recorded(claim_id=value.claim_id, documents=value.scanned.documents, score=value.scored.score))

    @perennial.task('mix01_blocker', execution=perennial.Execution.SHARED, timeout=GATED_BODY_TIMEOUT, retry=block_retry)
    async def blocker(attempt: perennial.AsyncAttempt, value: BlockIn) -> perennial.TaskResult[Blocked]:
        await ledger.record_start_async('block', value.claim_id, facts_of(attempt))
        if attempt.number == 1:
            time.sleep(value.seconds)  # blocks the event loop of the shared child on purpose  # noqa: ASYNC251 -- the program under test blocks the loop on purpose
        await ledger.apply_effect_async('block', value.claim_id, facts_of(attempt))
        return perennial.Ok(Blocked(claim_id=value.claim_id))

    @perennial.durable_function('mix01_intake', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def intake(ctx: perennial.AsyncWorkflowContext, claim: Claim) -> perennial.WorkflowResult[Recorded]:
        scan = await ctx.start_step(scan_documents, ScanIn(claim_id=claim.claim_id))
        score = await ctx.start_step(score_claim, ScoreIn(claim_id=claim.claim_id))
        scanned, scored = await ctx.wait_all(scan, score)
        match scanned:
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match scored:
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match await ctx.run_step(record, RecordIn(claim_id=claim.claim_id, scanned=scanned.value, scored=scored.value, hold=claim.hold_record)):
            case perennial.Completed(recorded):
                return perennial.Ok(recorded)
            case perennial.NotCompleted() as failure:
                return failure

    definitions = perennial.Definitions(
        tasks=(scan_documents, score_claim, record, blocker), workflows=(intake,),
    )
    return Program(
        definitions=definitions, intake=intake, scan_documents=scan_documents, score_claim=score_claim, record=record,
        blocker=blocker,
    )


ISOLATED_PROCESSES: Final = 2
SEATS_PER_SHARED_PROCESS: Final = 4


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app`: the worker app of the program (locator `tests.e2e.scenarios.programs.claims:app`)."""
    if name == 'app':
        worker = mixed_worker('mix01', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
        return worker_app(program().definitions, worker)
    raise AttributeError(name)
