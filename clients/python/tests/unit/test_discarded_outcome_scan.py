"""`scan_discarded_outcomes`: `_ = <call of perennial>` is a host problem, `ignore(...)` and a looked-at outcome are not."""

from __future__ import annotations


import perennial
from perennial import AsyncAttempt, AsyncWorkflowContext, Ok, TaskResult, WorkflowResult
from perennial.core.client_checks import HostSubject, scan_discarded_outcomes


@perennial.task('scan_target', execution=perennial.Execution.SHARED, timeout=__import__('datetime').timedelta(seconds=5))
async def _target(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
    _ = attempt
    return Ok(x)


async def _discards_a_send(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
    _ = await attempt.app.send(_target, x)
    return Ok(x)


async def _ignores_a_send(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
    perennial.ignore(await attempt.app.send(_target, x))
    return Ok(x)


async def _looks_at_a_send(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
    match await attempt.app.send(_target, x):
        case perennial.Sent():
            pass
        case _:
            pass
    return Ok(x)


async def _discards_a_plain_value(attempt: AsyncAttempt, x: int) -> TaskResult[int]:
    _ = attempt
    _ = len(str(x))
    return Ok(x)


async def _discards_a_context_call(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
    _ = await ctx.run_step(_target, x)
    return Ok(x)


async def _discards_a_passed_up_step(ctx: AsyncWorkflowContext, x: int) -> WorkflowResult[int]:
    _ = (await ctx.run_step(_target, x)).passed_up()
    return Ok(x)


def test_a_discarded_step_that_is_passed_up_is_a_host_problem() -> None:
    [finding] = scan_discarded_outcomes(_discards_a_passed_up_step, HostSubject('WORKFLOW_VERSION', name='w', version=1))
    assert '_ = ctx.run_step(...)' in str(finding['detail'])


def test_a_discarded_call_of_perennial_is_a_host_problem_with_its_line() -> None:
    findings = scan_discarded_outcomes(_discards_a_send, HostSubject('TASK', name='x'))
    assert [f['code'] for f in findings] == ['OUTCOME_DISCARDED_WITHOUT_IGNORE']
    assert findings[0]['subject'] == {'kind': 'TASK', 'name': 'x'}
    assert '_ = attempt.app.send(...)' in str(findings[0]['detail'])


def test_a_discarded_step_of_the_context_is_a_host_problem() -> None:
    assert len(scan_discarded_outcomes(_discards_a_context_call, HostSubject('WORKFLOW_VERSION', name='w', version=1))) == 1


def test_ignore_and_a_looked_at_outcome_are_no_problem() -> None:
    assert scan_discarded_outcomes(_ignores_a_send, HostSubject('TASK', name='s')) == []
    assert scan_discarded_outcomes(_looks_at_a_send, HostSubject('TASK', name='s')) == []


def test_a_discarded_value_that_is_no_call_of_perennial_is_no_problem() -> None:
    assert scan_discarded_outcomes(_discards_a_plain_value, HostSubject('TASK', name='s')) == []
