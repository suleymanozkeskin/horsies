"""`app.repeat` of a lost write whose record is gone: no call can tell whether the write committed.

The outcome is the `Maybe...` of the verb with `OutcomeUnknowable`. A `Not...` would say that nothing was written, and a
caller that sends again then has two runs."""

from __future__ import annotations

import json
from typing import Any, cast

import pytest

import horsies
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
        ('app.repeat.send', horsies.MaybeSent, TASK_RUN),
        ('app.repeat.send_batch', horsies.MaybeBatchSent, TASK_RUN),
        ('app.repeat.start', horsies.MaybeStarted, FLOW_RUN),
        ('app.repeat.start_batch', horsies.MaybeBatchStarted, FLOW_RUN),
        ('app.repeat.signal', horsies.MaybeSignaled, FLOW_RUN),
        ('app.repeat.signal_or_start', horsies.MaybeSignaledOrStarted, FLOW_RUN),
        ('app.repeat.rerun_task', horsies.MaybeRerun, TASK_RUN),
        ('app.repeat.rerun_workflow', horsies.MaybeRerun, FLOW_RUN),
        ('app.repeat.keyed_send', horsies.MaybeKeyedSent, TASK_RUN),
        ('app.repeat.keyed_send_batch', horsies.MaybeKeyedBatchSent, TASK_RUN),
        ('app.repeat.keyed_start', horsies.MaybeKeyedStarted, FLOW_RUN),
        ('app.repeat.keyed_start_batch', horsies.MaybeKeyedBatchStarted, FLOW_RUN),
        ('app.repeat.keyed_signal', horsies.MaybeKeyedSignaled, FLOW_RUN),
        ('app.repeat.keyed_rerun_task', horsies.MaybeKeyedRerun, TASK_RUN),
        ('app.repeat.keyed_rerun_workflow', horsies.MaybeKeyedRerun, FLOW_RUN),
    ],
)
def test_a_repeat_whose_first_record_is_gone_says_maybe_and_never_not(
    call: str, maybe: type[object], run: horsies.AnyRunRef
) -> None:
    kind, run_id = ('task', TASK_UUID) if isinstance(run, horsies.TaskRunRef) else ('workflow', WORKFLOW_UUID)
    reply = _unknowable_reply(kind, str(run_id))
    outcome = outcome_of(CALLS['repeat'][call](surface_over(reply)))
    assert isinstance(outcome, maybe), outcome
    # SAFETY: each class of the table has `reason` and `to_text`; those of one run have `run`, those of a batch `runs`
    found = cast('Any', outcome)
    assert isinstance(found.reason, horsies.OutcomeUnknowable), found
    assert found.reason.retry is horsies.RetryCondition.RECONCILE_BY_IDS
    assert found.to_text() == 'sample lost call'
    assert getattr(found, 'run', run) == run and getattr(found, 'runs', (run,)) == (run,)
