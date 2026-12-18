# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A task whose body stands at a gate until the harness opens it, then applies one effect.

Used by the control scenarios, where a run must be in a known place (a step running, a body at its gate) when a
command arrives. The gate name is `<stage>:<label>`: one gate per stage and run label, so each run of a scenario opens
its own gates. The body records its start (stage, label), waits at the gate, applies the effect (stage, label), and
returns `Done`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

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


def gate_name(stage: str, label: str) -> str:
    return f'{stage}:{label}'


def gated_task(name: str, stage: str, mode: Mode, *, retry: horsies.Retry | None = None) -> Any:
    """The task `name` of the stage `stage`, on the seat kind of `mode` (a `def` body on thread seats)."""
    execution = mode.execution
    policy = retry if retry is not None else horsies.Retry.none()
    if mode.blocking:

        @horsies.task(name, execution=execution, timeout=GATED_BODY_TIMEOUT, retry=policy)
        def body(attempt: horsies.Attempt, value: Label) -> horsies.TaskResult[Done]:
            ledger.record_start(stage, value.label, facts_of(attempt))
            closed = ledger.wait_gate(gate_name(stage, value.label))
            if closed is not None:
                raise RuntimeError(f'{stage} {value.label}: the gate {closed.gate} was never opened')
            ledger.apply_effect(stage, value.label, facts_of(attempt))
            return horsies.Ok(Done(stage=stage, label=value.label))

        return body

    @horsies.task(name, execution=execution, timeout=GATED_BODY_TIMEOUT, retry=policy)
    async def async_body(attempt: horsies.AsyncAttempt, value: Label) -> horsies.TaskResult[Done]:
        await ledger.record_start_async(stage, value.label, facts_of(attempt))
        closed = await ledger.wait_gate_async_by_polls(gate_name(stage, value.label))
        if closed is not None:
            raise RuntimeError(f'{stage} {value.label}: the gate {closed.gate} was never opened')
        await ledger.apply_effect_async(stage, value.label, facts_of(attempt))
        return horsies.Ok(Done(stage=stage, label=value.label))

    return async_body
