# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A task whose body stands at a gate until the harness opens it, then applies one effect.

Used by the control scenarios, where a run must be in a known place (a step running, a body at its gate) when a
command arrives. The gate name is `<stage>:<label>`: one gate per stage and run label, so each run of a scenario opens
its own gates. The body records its start (stage, label), waits at the gate, applies the effect (stage, label), and
returns `Done`.
A body that is asked to stop while it waits returns at once without its effect: a cooperative body, which every seat
kind (a thread seat cannot be cancelled) can end.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Never

import horsies
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import GATED_BODY_TIMEOUT, Mode, facts_of


@dataclass(frozen=True)
class Label:
    """The input of every gated body and every workflow of a control scenario: the run label (`P1`, `C2`, ...)."""

    label: str


@dataclass(frozen=True)
class Done:
    stage: str
    label: str


def stop_requested(attempt: horsies.Attempt | horsies.AsyncAttempt) -> bool:
    return isinstance(attempt.stop_request(), horsies.StopRequested)


def gate_name(stage: str, label: str) -> str:
    return f'{stage}:{label}'


def gated_task(
    name: str, stage: str, mode: Mode, *, retry: horsies.Retry | None = None, cooperative: bool = True
) -> horsies.Task[Label, Done, Never]:
    """The task `name` of the stage `stage`, on the seat kind of `mode` (a `def` body on thread seats). A body that is
    not `cooperative` never looks at its stop request: only the engine's forced stop ends it."""
    execution = mode.execution
    policy = retry if retry is not None else horsies.Retry.none()
    if mode.blocking:

        @horsies.task(name, execution=execution, timeout=GATED_BODY_TIMEOUT, retry=policy)
        def body(attempt: horsies.Attempt, value: Label) -> horsies.TaskResult[Done]:
            ledger.record_start(stage, value.label, facts_of(attempt))
            closed = ledger.wait_gate_or_stop(gate_name(stage, value.label), lambda: cooperative and stop_requested(attempt))
            match closed:
                case ledger.GateStopped():
                    return horsies.Ok(Done(stage=stage, label=value.label))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'{stage} {value.label}: the gate {closed.gate} was never opened')
                case None:
                    pass
            ledger.apply_effect(stage, value.label, facts_of(attempt))
            return horsies.Ok(Done(stage=stage, label=value.label))

        return body

    @horsies.task(name, execution=execution, timeout=GATED_BODY_TIMEOUT, retry=policy)
    async def async_body(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        await ledger.record_start_async(stage, value.label, facts_of(attempt))
        closed = await ledger.wait_gate_or_stop_async(gate_name(stage, value.label), lambda: cooperative and stop_requested(attempt))
        match closed:
            case ledger.GateStopped():
                return horsies.Ok(Done(stage=stage, label=value.label))
            case ledger.GateTimedOut():
                raise RuntimeError(f'{stage} {value.label}: the gate {closed.gate} was never opened')
            case None:
                pass
        await ledger.apply_effect_async(stage, value.label, facts_of(attempt))
        return horsies.Ok(Done(stage=stage, label=value.label))

    return async_body
