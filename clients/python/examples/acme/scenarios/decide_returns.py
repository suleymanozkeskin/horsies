# clients/python/examples/acme/scenarios/decide_returns.py
"""Give the decisions that the waiting review runs need.

    uv run python -m examples.acme.scenarios decide-returns

Each open `returns_review` run that waits gets the decision to write the item
off. Each open `fraud_review` run that waits gets the decision to refuse the
refund. A dedup key per run makes a second call of this scenario write nothing.
"""

from __future__ import annotations

from perennial import (
    DurableFunction,
    Error,
    Found,
    MaybeKeyedSignaled,
    NotPublishedYet,
    NotRead,
    NotSignaled,
    PageCursor,
    Published,
    RunFilter,
    Signal,
    Signaled,
    WorkflowRunId,
    WorkflowRunStateCode,
    WorkflowRunSummary,
)

from ..app import app
from ..workflows import REVIEW_STAGE, ReviewStage
from ..workflows.fraud_review import RefundChoice, RefundDecision, fraud_review
from ..workflows.returns_review import ReturnChoice, ReturnDecision, returns_review
from . import bullet, heading, say

_PAGE_SIZE = 100


def _open_runs[In, T, E: Error](
    workflow: DurableFunction[In, T, E],
) -> list[WorkflowRunId] | None:
    """The active runs of one workflow. None after it printed why not."""
    runs: list[WorkflowRunId] = []
    cursor: PageCursor | None = None
    only_active = RunFilter.open_workflow_runs(
        workflow=workflow, states=frozenset({WorkflowRunStateCode.ACTIVE}),
    )
    while True:
        match app.ops.list_runs(only_active, page_size=_PAGE_SIZE, after=cursor):
            case Found(page):
                runs.extend(
                    row.run_id for row in page.items if isinstance(row, WorkflowRunSummary)
                )
                cursor = page.next_page
            case NotRead(reason):
                say(f'cannot list the runs: {reason.code}')
                return None
        if cursor is None:
            return runs


def _send_decision[In, T, E: Error](
    workflow: DurableFunction[In, T, E],
    run_id: WorkflowRunId,
    decision: Signal,
) -> str:
    """Signal one run. Returns what happened, as text."""
    run = workflow.ref(run_id)
    dedup_key = f'decide:{run_id.to_text()}'
    outcome = app.signal(run, decision, dedup_key=dedup_key)
    if isinstance(outcome, MaybeKeyedSignaled):
        # The dedup key makes the same call safe.
        outcome = app.signal(run, decision, dedup_key=dedup_key)
    match outcome:
        case Signaled(sent):
            return f'decision sent: {sent.delivery.value}'
        case NotSignaled(reason):
            return f'decision refused: {reason.code}'
        case MaybeKeyedSignaled(reason):
            return f'reply lost twice, run this again: {reason.code}'


def _decide[In, T, E: Error](
    workflow: DurableFunction[In, T, E],
    run_id: WorkflowRunId,
    decision: Signal,
) -> str:
    """Signal one run when it waits for a person."""
    match app.published(workflow.ref(run_id), REVIEW_STAGE):
        case Published(stage):
            match stage:
                case ReviewStage.WAITING_FOR_PERSON:
                    return _send_decision(workflow, run_id, decision)
                case ReviewStage.DECIDED:
                    return 'has its decision'
        case NotPublishedYet():
            return 'does not wait for a person'
        case NotRead(reason):
            return f'cannot read the run: {reason.code}'


def _decide_all[In, T, E: Error](
    workflow: DurableFunction[In, T, E],
    name: str,
    decision: Signal,
) -> bool:
    """Decide each waiting run of one workflow. False when the list failed."""
    heading(name)
    runs = _open_runs(workflow)
    if runs is None:
        return False
    if not runs:
        bullet('no open run')
    for run_id in runs:
        say(f'{run_id.to_text()}  {_decide(workflow, run_id, decision)}')
    return True


def run() -> int:
    """Write off the damaged items and refuse the waiting refunds."""
    heading('Acme Clothing: decide returns')
    returns_listed = _decide_all(
        returns_review,
        'returns_review: write off',
        ReturnDecision(choice=ReturnChoice.WRITE_OFF),
    )
    refunds_listed = _decide_all(
        fraud_review,
        'fraud_review: refuse the refund',
        RefundDecision(choice=RefundChoice.REFUSE),
    )
    return 0 if returns_listed and refunds_listed else 1
