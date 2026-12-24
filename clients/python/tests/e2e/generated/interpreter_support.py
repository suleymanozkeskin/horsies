# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What the async and the blocking interpreters share: their state, the answer helpers and the set of definitions."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import horsies
from tests.e2e.generated.program_text import entry_text
from tests.e2e.generated.palette_types import GenAsk, GenError, GenNote, GenTight, NodeValue, RunIn, RunSummary

JsonEntry = dict[str, object]


class TasksBehindALookup:
    """The palette tasks behind an attribute that is found at run time: the scan of `horsies check` runs no code of the
    program, so it cannot name a task that this object gives."""

    def __init__(self, tasks: object) -> None:  # SAFETY: the lookup forwards each attribute of any task set
        self._tasks = tasks

    def __getattr__(self, name: str) -> object:  # SAFETY: the value is a task of the palette; the caller reads this object as the task set
        # kein-slop: ignore[no-dynamic-getattr] -- the dynamic read is the subject: a target that no static read can name
        return getattr(self._tasks, name)


class BodyRaised(Exception):
    """The scripted raise of a body that ends with `BodyRaises`: the run blocks."""

WAIT_ANSWERS = (
    horsies.First,
    horsies.Second,
    horsies.Third,
    horsies.Fourth,
    horsies.Fifth,
    horsies.Sixth,
    horsies.Seventh,
    horsies.Eighth,
)
"""The answer classes of `wait_first`, in member order. `MAX_WAIT_MEMBERS` of the generator is below their count."""


@dataclass(frozen=True, slots=True)
class ReadRecord:
    """One execution of a `Read` or `Record` statement: where it ran (`path`, statement `position`), what it read and the text of
    its answer. Every execution of a body (the first and each replay) adds one record."""

    path: str
    position: int
    kind: str
    answer: str


class ReadLog:
    """The answers of every context read of one case, in the order they were given (design 4, `replay_stable_reads`). The test
    runtime runs the bodies in the test process, so the interpreters append here. The runner clears it before each case."""

    def __init__(self) -> None:
        self._records: list[ReadRecord] = []

    def append(self, record: ReadRecord) -> None:
        self._records.append(record)

    def clear(self) -> None:
        self._records.clear()

    def records(self) -> tuple[ReadRecord, ...]:
        return tuple(self._records)


@dataclass(frozen=True, slots=True)
class SendRecord:
    """One execution of a `Send` that made a task run, or named the run of an equal earlier send: the path of the run whose
    body sent it, the path of the work and the ref that the answer gave. A task run that a body sent is not a step of the
    sender, so no list read finds it; the observer reads it through this ref."""

    sender: str
    work_path: str
    task_name: str
    run: horsies.TaskRunRef[object, object, object]


class SendLog:
    """The task runs that the bodies of one case sent (design 4). The test runtime runs the bodies in the test process, so the
    interpreters append here, as to the read log. The runner clears it before each case."""

    def __init__(self) -> None:
        self._records: list[SendRecord] = []

    def append(self, record: SendRecord) -> None:
        self._records.append(record)

    def clear(self) -> None:
        self._records.clear()

    def records(self) -> tuple[SendRecord, ...]:
        return tuple(self._records)


@dataclass(frozen=True, slots=True)
class StartRecord:
    """One execution of a `StartRun`: the path of the run whose body started the run at `child_path`. A started run is a root
    of its own tree, so no list read names its maker; the observer reads it here."""

    sender: str
    child_path: str


class StartLog:
    """The workflow runs that the bodies of one case started (design 4); the runner clears it before each case."""

    def __init__(self) -> None:
        self._records: list[StartRecord] = []

    def append(self, record: StartRecord) -> None:
        self._records.append(record)

    def clear(self) -> None:
        self._records.clear()

    def records(self) -> tuple[StartRecord, ...]:
        return tuple(self._records)


@dataclass(frozen=True, slots=True)
class HookRecord:
    """One end hook task run that a palette body started: its path (`<subject>.hook`), the subject work path and its ref."""

    path: str
    subject: str
    run: horsies.TaskRunRef[object, object, object]


class HookLog:
    """The end hook task runs of one case that runs its bodies in this process (test runtime); the test runtime runner and
    the live driver clear it before each case."""

    def __init__(self) -> None:
        self._records: list[HookRecord] = []

    def append(self, record: HookRecord) -> None:
        self._records.append(record)

    def clear(self) -> None:
        self._records.clear()

    def records(self) -> tuple[HookRecord, ...]:
        return tuple(self._records)


@dataclass(slots=True)
class RunState:
    """What one execution of a durable body has made so far: the handles by label and the summary entries."""

    handles: dict[str, Any]  # SAFETY: the handles of the interpreters hold values of different kinds (tasks, workflows, signals) by name
    entries: list[JsonEntry]


@dataclass(frozen=True, slots=True)
class WorkflowSet:
    """The workflow definitions of one palette."""

    durable_v1: horsies.DurableFunction[RunIn, RunSummary, GenError]
    durable_v2: horsies.DurableFunction[RunIn, RunSummary, GenError]
    graph: horsies.Graph[RunIn, NodeValue]


def payload_text(payload: object) -> str:  # SAFETY: the value is the payload or the answer of an app call, of any type; the function checks its type before it reads it
    """The text that a received signal carries."""
    match payload:
        case GenNote(text=text):
            return text
        case GenTight(word=word):
            return word
        case GenAsk(question=question):
            return question
        case _:
            raise AssertionError(f'unknown signal payload {payload!r}')


def wait_answer(answer: object) -> tuple[int, object] | None:  # SAFETY: the value is the payload or the answer of an app call, of any type; the function checks its type before it reads it
    """The member index and the value of a `wait_first` answer, or `None` for `TimeReached`."""
    if isinstance(answer, horsies.TimeReached):
        return None
    for index, answer_class in enumerate(WAIT_ANSWERS):
        if isinstance(answer, answer_class):
            return index, answer.value
    raise AssertionError(f'unknown wait answer {answer!r}')


def trail_of(state: RunState) -> tuple[str, ...]:
    """The summary entries of a body so far, as canonical texts (the trail of a `GenError` that ends the body)."""
    return tuple(entry_text(entry) for entry in state.entries)
