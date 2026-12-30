"""Facts of the palette that both the generator and the model use (design 1.2).

One table per fact. The palette package builds the real definitions from the same names.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, Literal, get_args

from tests.e2e.generated.bounds import MAX_ATTEMPTS

PaletteTask = Literal[
    'gen_task_none',
    'gen_task_declared',
    'gen_task_loss',
    'gen_task_exponential',
    'gen_task_slow',
    'gen_task_fanout',
    'gen_task_refuse',
    'gen_task_wait',
    'gen_db_step',
    'gen_db_step_retry',
    'gen_hook_task',
]
RetryTrigger = Literal['DECLARED', 'LOSS']
SignalName = Literal['GenNote', 'GenTight', 'GenAsk']
StepKind = Literal['queued', 'inline', 'database']

ALL_PALETTE_TASKS: Final[tuple[str, ...]] = get_args(PaletteTask)
ALL_SIGNALS: Final[tuple[str, ...]] = get_args(SignalName)

# The declared errors of the palette (`GenError.code`). Generator tuning: two codes tell apart a wrong code.
ERROR_CODES: Final[tuple[str, ...]] = ('ERR_A', 'ERR_B', 'ERR_C')


@dataclass(frozen=True, slots=True)
class RetrySpec:
    """Retry policy of one palette task. `delay_units` is whole time units between attempts; 0 stays inside the window."""

    max_attempts: int
    delay_units: int
    retry_on: frozenset[RetryTrigger]


NO_TRIGGER: Final[frozenset[RetryTrigger]] = frozenset()
DECLARED_ONLY: Final[frozenset[RetryTrigger]] = frozenset({'DECLARED'})
LOSS_ONLY: Final[frozenset[RetryTrigger]] = frozenset({'LOSS'})
BOTH_TRIGGERS: Final[frozenset[RetryTrigger]] = frozenset({'DECLARED', 'LOSS'})

# Design 1.2 table. `gen_task_slow` lists no retry codes there; the palette package must retry it on the declared error
# (open question Q-SLOW-RETRY-ON in the report). `gen_task_fanout` has no retry.
RETRY_SPECS: Final[dict[PaletteTask, RetrySpec]] = {
    'gen_task_none': RetrySpec(1, 0, NO_TRIGGER),
    'gen_task_declared': RetrySpec(3, 0, DECLARED_ONLY),
    'gen_task_loss': RetrySpec(3, 0, LOSS_ONLY),
    'gen_task_exponential': RetrySpec(3, 0, BOTH_TRIGGERS),
    'gen_task_slow': RetrySpec(2, 1, DECLARED_ONLY),
    'gen_task_fanout': RetrySpec(1, 0, NO_TRIGGER),
    'gen_task_refuse': RetrySpec(1, 0, NO_TRIGGER),
    'gen_task_wait': RetrySpec(2, 1, DECLARED_ONLY),
    'gen_db_step': RetrySpec(1, 0, NO_TRIGGER),
    'gen_db_step_retry': RetrySpec(2, 0, DECLARED_ONLY),
    'gen_hook_task': RetrySpec(1, 0, NO_TRIGGER),
}

# Design 1.2: the delay before a retry of a task with `delay_units` 0. It stays inside the window (`SETTLE_STEP_SECONDS`).
FAST_RETRY_SECONDS: Final[int] = 1
EXPONENTIAL_RETRY_SECONDS_MAXIMUM: Final[int] = 4
EXPONENTIAL_TASK: Final[PaletteTask] = 'gen_task_exponential'


def fast_retry_seconds(task: PaletteTask, failed_attempt: int) -> int:
    """The delay between the end of attempt `failed_attempt` and the next attempt of a task with `delay_units` 0: fixed, or
    doubled after each attempt up to the maximum for the exponential task."""
    if task == EXPONENTIAL_TASK:
        return min(FAST_RETRY_SECONDS * 2 ** (failed_attempt - 1), EXPONENTIAL_RETRY_SECONDS_MAXIMUM)
    return FAST_RETRY_SECONDS


# Which palette tasks each step kind may call.
QUEUED_TASKS: Final[tuple[PaletteTask, ...]] = (
    'gen_task_none',
    'gen_task_declared',
    'gen_task_loss',
    'gen_task_exponential',
    'gen_task_slow',
)
DATABASE_TASKS: Final[tuple[PaletteTask, ...]] = ('gen_db_step', 'gen_db_step_retry')
FANOUT_TASK: Final[PaletteTask] = 'gen_task_fanout'
LIMITED_TASKS: Final[tuple[PaletteTask, ...]] = ('gen_task_refuse', 'gen_task_wait')
"""Tasks that name a run limit of one place. A run of each is made only by a `Send` (a step or a node of one of them is not
generated), and every run of them in a case is made by one run's body, so the order of arrival is the statement order."""
SEND_TASKS: Final[tuple[PaletteTask, ...]] = (*QUEUED_TASKS, *LIMITED_TASKS)
"""Palette tasks that a `Send` may call."""

# `gen_task_refuse`: one place, a full limit refuses the send. `gen_task_wait`: one place, a full limit makes the run wait
# for its place in arrival order. `gen_task_wait` retries on the declared error after one unit, so that its place stays held
# across a window ("a retry keeps the place": durable-reach-design.md, run limits).
RunLimitWhenFull = Literal['REFUSE', 'WAIT']
LIMIT_OF_TASK: Final[dict[PaletteTask, RunLimitWhenFull]] = {'gen_task_refuse': 'REFUSE', 'gen_task_wait': 'WAIT'}

# Buffer limit of each signal type per run (design 1.2). `GenAsk` has no stated limit: 4 as `GenNote` (open question).
SIGNAL_BUFFER_LIMITS: Final[dict[SignalName, int]] = {'GenNote': 4, 'GenTight': 1, 'GenAsk': 4}

# Signals each form accepts (design 1.2: graph signals take no reply, so `GenAsk` is durable only).
DURABLE_SIGNALS: Final[tuple[SignalName, ...]] = ('GenNote', 'GenTight', 'GenAsk')
GRAPH_SIGNALS: Final[tuple[SignalName, ...]] = ('GenNote', 'GenTight')

# The crash points that a case can arm, by their client text (core/model/src/core/crash_points.rs `wire_text`). No case draws
# `AFTER_RECORDED_CALL_COMMIT` and `AFTER_SEGMENT_COMMIT`: a new member of the list would change the case of each seed.
# No case draws `CHILD_PROCESS_DIES_IN_WAKE_UP` either: its crashes count against the crash limit of the run.
CRASH_POINTS: Final[tuple[str, ...]] = (
    'AFTER_SEND_COMMIT',
    'AFTER_CLAIM_COMMIT',
    'AFTER_BEGIN_COMMIT',
    'CHILD_PROCESS_DIES_IN_BODY',
    'BEFORE_END_COMMIT',
    'AFTER_END_COMMIT',
    'AFTER_WAKE_UP_CLAIM_COMMIT',
    'AFTER_WAKE_UP_BEGIN_COMMIT',
    'BEFORE_WAKE_UP_SLICE_COMMIT',
    'AFTER_WAKE_UP_SLICE_COMMIT',
    'AFTER_FRONTIER_COMMIT',
    'BEFORE_DATABASE_STEP_COMMIT',
    'AFTER_QUARANTINE_COMMIT',
    'AFTER_RUN_END_BEFORE_NOTICE',
)


def check_spec_bounds() -> None:
    """Defect check: no retry policy exceeds the attempt bound of the grammar."""
    for task, spec in RETRY_SPECS.items():
        assert spec.max_attempts <= MAX_ATTEMPTS, f'palette task {task} exceeds MAX_ATTEMPTS'
