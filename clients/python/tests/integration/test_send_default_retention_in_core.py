# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A send or start carries a retention only when the call names one; otherwise it sends none and the core takes the
registered definition's retention class. So a request holds only what its caller gave."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta
from typing import Never
from zoneinfo import ZoneInfo

import psycopg
import pytest

import horsies
from horsies._catalog import wire_context as wc
from horsies.core.durable import encode_opt_ctx_retention
from horsies.core.wire_reads import build_schedule_create_or_change_call
from horsies.core.wire_sends import build_send_task_call, build_start_workflow_call
from tests.flow_support import Num, open_runtime


@horsies.task(
    'sr_default_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
)
async def _default_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@horsies.task(
    'sr_forever_task',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.forever(),
)
async def _forever_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


@horsies.durable_function(
    'sr_default_wf',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
)
async def _default_wf(ctx: horsies.AsyncWorkflowContext, value: Num) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value.n)


@horsies.durable_function(
    'sr_forever_wf',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
    retention=horsies.Retention.forever(),
)
async def _forever_wf(ctx: horsies.AsyncWorkflowContext, value: Num) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(value.n)


DEFINITIONS = horsies.Definitions(
    tasks=(_default_task, _forever_task),
    workflows=(_default_wf, _forever_wf),
    default_retention=horsies.Retention.days(30),
)


def _class_of_task_run(db_url: str, run_id: uuid.UUID) -> tuple[int, int | None]:
    with psycopg.connect(db_url) as conn, conn.cursor() as cur:
        cur.execute(
            'SELECT c.kind, c.period_days FROM horsies.horsies_task_runs r '
            'JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id '
            'WHERE r.id = %s',
            (run_id,),
        )
        row = cur.fetchone()
        assert row is not None
        return (int(row[0]), None if row[1] is None else int(row[1]))


def _class_of_workflow_run(db_url: str, run_id: uuid.UUID) -> tuple[int, int | None]:
    with psycopg.connect(db_url) as conn, conn.cursor() as cur:
        cur.execute(
            'SELECT c.kind, c.period_days FROM horsies.horsies_workflow_runs r '
            'JOIN horsies.horsies_retention_classes c ON c.retention_class_id = r.retention_class_id '
            'WHERE r.id = %s',
            (run_id,),
        )
        row = cur.fetchone()
        assert row is not None
        return (int(row[0]), None if row[1] is None else int(row[1]))


@pytest.mark.parametrize(('task', 'workflow'), [(_default_task, _default_wf), (_forever_task, _forever_wf)])
def test_send_wire_omits_the_retention_that_the_call_does_not_name(
    task: horsies.Task[Num, int, Never], workflow: horsies.DurableFunction[Num, int, Never]
) -> None:
    built = build_send_task_call(
        task,
        Num(1),
        key=None,
        deadline=None,
        delay=None,
        priority=None,
        retention=None,
        queue=None,
    )
    assert isinstance(built, tuple), built
    payload = json.loads(built[0].decode('utf-8'))
    assert 'retention' not in payload['args']['item'], payload

    wf_built = build_start_workflow_call(
        workflow,
        Num(1),
        key=None,
        deadline=None,
        delay=None,
        priority=None,
        retention=None,
    )
    assert isinstance(wf_built, tuple), wf_built
    wf_payload = json.loads(wf_built[0].decode('utf-8'))
    assert 'retention' not in wf_payload['args']['item'], wf_payload

    assert (
        encode_opt_ctx_retention(None, wc.CtxSendReqRetentionDays, wc.CtxSendReqRetentionForever) is None
    )
    assert (
        encode_opt_ctx_retention(None, wc.CtxStartReqRetentionDays, wc.CtxStartReqRetentionForever) is None
    )
    assert (
        encode_opt_ctx_retention(
            None,
            wc.CtxSignalOrStartReqStartRetentionDays,
            wc.CtxSignalOrStartReqStartRetentionForever,
        )
        is None
    )

    sched_built = build_schedule_create_or_change_call(
        is_change=False,
        name='sr.default.sched',
        target=_default_task,
        input_val=Num(1),
        pattern=horsies.SchedulePattern.interval(timedelta(hours=1)),
        timezone_val=ZoneInfo('UTC'),
        catch_up=1,
        reason='test default retention',
        retention=None,
        priority=None,
        deadline_after=None,
    )
    assert isinstance(sched_built, tuple), sched_built
    sched_payload = json.loads(sched_built[0].decode('utf-8'))
    assert 'retention' not in sched_payload['args'], sched_payload


def _class_of_schedule(db_url: str, name: str) -> tuple[int, int | None]:
    with psycopg.connect(db_url) as conn, conn.cursor() as cur:
        cur.execute(
            'SELECT c.kind, c.period_days FROM horsies.horsies_schedule_definitions d '
            'JOIN horsies.horsies_schedule_names n ON n.schedule_name_id = d.schedule_name_id '
            'JOIN horsies.horsies_retention_classes c ON c.retention_class_id = d.retention_class_id '
            'WHERE n.name = %s',
            (name,),
        )
        row = cur.fetchone()
        assert row is not None
        return (int(row[0]), None if row[1] is None else int(row[1]))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_send_start_and_schedule_land_in_registered_default_retention_class(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent_default = await runtime.app.send(_default_task, Num(1))
        assert isinstance(sent_default, horsies.Sent), sent_default
        sent_explicit = await runtime.app.send(_default_task, Num(2), retention=horsies.Retention.forever())
        assert isinstance(sent_explicit, horsies.Sent), sent_explicit
        started_default = await runtime.app.start(_default_wf, Num(3))
        assert isinstance(started_default, horsies.Started), started_default
        started_explicit = await runtime.app.start(_default_wf, Num(4), retention=horsies.Retention.forever())
        assert isinstance(started_explicit, horsies.Started), started_explicit
        created_sched = await runtime.app.schedules.create(
            'sr.default.live',
            _default_task,
            Num(5),
            pattern=horsies.SchedulePattern.interval(timedelta(hours=1)),
            timezone=ZoneInfo('UTC'),
            catch_up=1,
            reason='default retention',
        )
        assert isinstance(created_sched, horsies.ScheduleCreated), created_sched
        assert _class_of_task_run(db_url, sent_default.run.id._uuid) == (1, 30)
        assert _class_of_task_run(db_url, sent_explicit.run.id._uuid) == (2, None)
        assert _class_of_workflow_run(db_url, started_default.run.id._uuid) == (1, 30)
        assert _class_of_workflow_run(db_url, started_explicit.run.id._uuid) == (2, None)
        assert _class_of_schedule(db_url, 'sr.default.live') == (1, 30)
