"""Holds of palette bodies on live workers (design 6.3: a body takes a gate only on a live worker).

The harness names the gates to hold in the process variable `PERENNIAL_GEN_HOLD`, a JSON list of `[stage, path]` pairs, before it
starts a worker. A held body waits at the ledger gate of each pair that names its path: `before_effect` (after its start is
recorded, before its effect) or `after_effect` (after its effect, only when it applied one). The harness kills the worker tree
or one child process while the body stands at its gate, then opens the gate, so a retry passes. Without the variable no body
waits: the test runtime and an unheld live body run as before.
"""

from __future__ import annotations

import json
from datetime import timedelta
from enum import Enum
from typing import Final, Literal, cast, get_args

from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, GATED_BODY_TIMEOUT
from tests import environment

HOLD_VARIABLE: Final = 'PERENNIAL_GEN_HOLD'
"""The process variable that holds the JSON list of the held gates."""

HoldStage = Literal['before_effect', 'after_effect']
HeldGate = tuple[HoldStage, str]
"""A gate that a live run holds: the stage and the path of the task run."""


class HoldTextError(Exception):
    """`PERENNIAL_GEN_HOLD` is not a JSON list of `[stage, path]` pairs. The message names the variable and the cause."""


def hold_text(gates: frozenset[HeldGate]) -> str:
    """The value of `PERENNIAL_GEN_HOLD` for the held `gates` (sorted, so equal sets give equal text)."""
    return json.dumps(sorted([stage, path] for stage, path in gates))


def _gate_of(item: object, text: str) -> HeldGate:  # SAFETY: the value is read from a hold file (JSON data of any type); the function checks its type before it reads it
    if not isinstance(item, list) or len(cast('list[object]', item)) != 2:  # SAFETY: the value is read from a hold file (JSON data of any type); the function checks its type before it reads it
        raise HoldTextError(f'{HOLD_VARIABLE} holds {item!r}, not a [stage, path] pair: {text!r}')
    stage, path = cast('list[object]', item)  # SAFETY: the value is read from a hold file (JSON data of any type); the function checks its type before it reads it
    if stage not in get_args(HoldStage) or not isinstance(path, str):
        raise HoldTextError(f'{HOLD_VARIABLE} holds {item!r}, not a [stage, path] pair: {text!r}')
    return (cast('HoldStage', stage), path)  # SAFETY: the check above proves that `stage` is one of the hold stages


def held_gates() -> frozenset[HeldGate]:
    """The gates named in `PERENNIAL_GEN_HOLD`; none when the variable is not set."""
    text = environment.optional_variable(HOLD_VARIABLE)
    if text is None:
        return frozenset()
    try:
        decoded = json.loads(text)
    except json.JSONDecodeError as cause:
        raise HoldTextError(f'{HOLD_VARIABLE} is not JSON: {cause}') from cause
    if not isinstance(decoded, list):
        raise HoldTextError(f'{HOLD_VARIABLE} is not a JSON list: {text!r}')
    return frozenset(_gate_of(item, text) for item in cast('list[object]', decoded))  # SAFETY: the value is read from a hold file (JSON data of any type); the function checks its type before it reads it


def gate_name(stage: HoldStage, path: str) -> str:
    """The ledger gate of a held body at `stage`."""
    return f'hold:{stage}:{path}'


def body_timeout() -> timedelta:
    """The timeout of a palette body: above the gate bound when some body is held, so only a closed gate ends it."""
    return GATED_BODY_TIMEOUT if held_gates() else BODY_TIMEOUT


class HoldGateNeverOpened(Exception):
    """A held body waited `ledger.GATE_BOUND` at a gate that the harness never opened (a harness failure)."""


def hold_blocking(stage: HoldStage, path: str) -> None:
    """Wait at the gate of `stage` when it is held for `path` (a `def` body)."""
    if (stage, path) not in held_gates():
        return
    timed_out = ledger.wait_gate(gate_name(stage, path))
    if timed_out is not None:
        raise HoldGateNeverOpened(f'{path}: gate {timed_out.gate} not opened within {ledger.GATE_BOUND}')


async def hold_async(stage: HoldStage, path: str) -> None:
    """Wait at the gate of `stage` when it is held for `path` (an `async def` body)."""
    if (stage, path) not in held_gates():
        return
    timed_out = await ledger.wait_gate_async(gate_name(stage, path))
    if timed_out is not None:
        raise HoldGateNeverOpened(f'{path}: gate {timed_out.gate} not opened within {ledger.GATE_BOUND}')


PLANT_VARIABLE: Final = 'PERENNIAL_GEN_PLANT'
"""The process variable that plants a product-like bug in the palette of a live worker (the proof that the live layer can fail)."""


class PlantedBug(Enum):
    """A bug that a live worker's palette may carry. `NONE`: the palette is as the model says."""

    NONE = 'none'
    NO_LOSS_RETRY = 'no_loss_retry'
    """A task that the model says retries a process loss has no retry at all: a killed attempt ends the run."""


class PlantTextError(Exception):
    """`PERENNIAL_GEN_PLANT` names no planted bug. The message names the variable and the text."""


def planted_bug() -> PlantedBug:
    """The bug named in `PERENNIAL_GEN_PLANT`; `NONE` when the variable is not set."""
    text = environment.optional_variable(PLANT_VARIABLE)
    if text is None:
        return PlantedBug.NONE
    try:
        return PlantedBug(text)
    except ValueError as cause:
        raise PlantTextError(f'{PLANT_VARIABLE} is {text!r}, not one of {[b.value for b in PlantedBug]}') from cause
