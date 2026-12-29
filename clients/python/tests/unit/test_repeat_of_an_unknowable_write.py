"""`app.repeat` of a lost write whose record is gone: no call can tell whether the write committed.

The outcome is the `Maybe...` of the verb with `OutcomeUnknowable`. A `Not...` would say that nothing was written, and a
caller that sends again then has two runs."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

import perennial
from tests.wire_answer_calls import CALLS, FLOW_RUN, TASK_RUN, TASK_UUID, WORKFLOW_UUID, CoreStandIn, outcome_of, surface_over
from tests.wire_answer_samples import WireReplyBytes


def _unknowable_reply(kind: str, run: str) -> CoreStandIn:
    record = {
        'class': 'OutcomeUnknowable',
        'code': 'OUTCOME_UNKNOWABLE',
        'retry': 'RECONCILE_BY_IDS',
        'subject': {'call': 'REPEAT', 'target': {'kind': 'run', 'run': {'kind': kind, 'id': run}}},
        'detail': 'the record of the lost call is gone',
        'run_ids': {'kind': 'runs', 'runs': [{'kind': kind, 'id': run}]},
    }
    return CoreStandIn(False, WireReplyBytes(json.dumps(record).encode('utf-8'), b''))


@pytest.mark.parametrize(
    ('call', 'maybe', 'run'),
    [
        ('app.repeat.send', perennial.MaybeSent, TASK_RUN),
        ('app.repeat.send_batch', perennial.MaybeBatchSent, TASK_RUN),
        ('app.repeat.start', perennial.MaybeStarted, FLOW_RUN),
        ('app.repeat.start_batch', perennial.MaybeBatchStarted, FLOW_RUN),
        ('app.repeat.signal', perennial.MaybeSignaled, FLOW_RUN),
        ('app.repeat.signal_or_start', perennial.MaybeSignaledOrStarted, FLOW_RUN),
        ('app.repeat.rerun_task', perennial.MaybeRerun, TASK_RUN),
        ('app.repeat.rerun_workflow', perennial.MaybeRerun, FLOW_RUN),
        ('app.repeat.keyed_send', perennial.MaybeKeyedSent, TASK_RUN),
        ('app.repeat.keyed_send_batch', perennial.MaybeKeyedBatchSent, TASK_RUN),
        ('app.repeat.keyed_start', perennial.MaybeKeyedStarted, FLOW_RUN),
        ('app.repeat.keyed_start_batch', perennial.MaybeKeyedBatchStarted, FLOW_RUN),
        ('app.repeat.keyed_signal', perennial.MaybeKeyedSignaled, FLOW_RUN),
        ('app.repeat.keyed_rerun_task', perennial.MaybeKeyedRerun, TASK_RUN),
        ('app.repeat.keyed_rerun_workflow', perennial.MaybeKeyedRerun, FLOW_RUN),
    ],
)
def test_a_repeat_whose_first_record_is_gone_says_maybe_and_never_not(
    call: str, maybe: type[object], run: perennial.AnyRunRef
) -> None:
    kind, run_id = ('task', TASK_UUID) if isinstance(run, perennial.TaskRunRef) else ('workflow', WORKFLOW_UUID)
    reply = _unknowable_reply(kind, str(run_id))
    outcome = outcome_of(CALLS['repeat'][call](surface_over(reply)))
    assert isinstance(outcome, maybe), outcome
    # SAFETY: each class of the table has `reason` and `to_text`; those of one run have `run`, those of a batch `runs`
    found = cast('Any', outcome)
    assert isinstance(found.reason, perennial.OutcomeUnknowable), found
    assert found.reason.retry is perennial.RetryCondition.RECONCILE_BY_IDS
    assert found.to_text() == 'sample lost call'
    assert getattr(found, 'run', run) == run and getattr(found, 'runs', (run,)) == (run,)
