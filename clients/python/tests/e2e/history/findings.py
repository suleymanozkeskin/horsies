"""The findings of the history predicates, the promises that each predicate checks, and the slice of a finding.

A finding names its predicate; `PREDICATE_SOURCES` names the promise ids (`spec/model/promises.toml`) and the claim ids
(`spec/model/guarantees.toml`) of each predicate, so a broken predicate points at a promise.

The slice of a finding is the part of the history about its subject: the records of its evidence, the records that share
an id with them, and the records that share an id with those (two steps, so a run brings its calls, its attempts, its
body starts and its effects). A long-run history adds the faults whose time overlaps the records of the slice, the
workers that held its attempts, the retry policies and its closing record. The checker runs on a slice alone as on a
whole history.
"""

from __future__ import annotations

import dataclasses
from collections import defaultdict
from dataclasses import dataclass
from typing import Final

from tests.e2e.history.form import (
    AttemptFact,
    FaultFired,
    FaultNotFired,
    HistoryClosed,
    Record,
    RepeatInvoked,
    TaskPolicy,
    WorkerExited,
    WorkerKilled,
    WorkerStarted,
)


@dataclass(frozen=True, slots=True)
class PredicateSource:
    """The promise ids and the claim ids that one predicate checks."""

    promises: tuple[str, ...]
    claims: tuple[str, ...]


PREDICATE_SOURCES: Final[dict[str, PredicateSource]] = {
    'effects_once': PredicateSource(
        ('RR5', 'C9', 'R1', 'D03p', 'D07p', 'D09p'),
        ('attempt-lost-with-worker', 'child-crash-one-attempt', 'steps-survive-a-worker-loss'),
    ),
    'one_end_per_run': PredicateSource(('E9', 'R3', 'E1', 'E3'), ('end-write-losses', 'late-write-refused')),
    'growing_fencing_tokens': PredicateSource(('C19', 'C20', 'RR5'), ('fencing-token', 'late-write-refused')),
    'legal_end_order': PredicateSource(('X02p', 'G4', 'D26p'), ('signal-at-a-suspend',)),
    'no_steps_after_stop': PredicateSource(('P8-7', 'D16p'), ('end-request-and-operator-commands',)),
    'bounded_wake_ups': PredicateSource(('D15p', 'D59p', 'D56p'), ('parallel-steps',)),
    'no_accepted_run_lost': PredicateSource(
        ('L2', 'D01p', 'R7', 'S23'),
        ('attempt-lost-with-worker', 'worker-kill-during-a-turn', 'claim-ahead-runs-once'),
    ),
    'maybe_resolved_one_way': PredicateSource(
        ('S23', 'S6', 'S12', 'D19p', 'R03p'), ('send-with-a-lost-reply', 'keyed-start-once'),
    ),
    'signals_once': PredicateSource(('D26p', 'E06p'), ('signal-at-a-suspend', 'signal-wait-survives-a-crash')),
}
"""The sources of each predicate. A unit test checks that every id exists and that no promise is retired."""


@dataclass(frozen=True, slots=True)
class Finding:
    """One broken predicate with its evidence."""

    predicate: str
    scenario: str
    subject: str
    expected: str
    observed: str
    evidence: tuple[str, ...]

    @property
    def promises(self) -> tuple[str, ...]:
        return PREDICATE_SOURCES[self.predicate].promises


@dataclass(frozen=True, slots=True)
class SubjectCount:
    """How many subjects one predicate checked. 0 means that the history gave it nothing to check: not exercised."""

    predicate: str
    subjects: int


@dataclass(frozen=True, slots=True)
class CheckReport:
    """The result of one checker run."""

    findings: tuple[Finding, ...]
    records: int
    scenarios: int
    subjects: tuple[SubjectCount, ...]

    @property
    def clean(self) -> bool:
        return not self.findings

    @property
    def not_exercised(self) -> tuple[str, ...]:
        return tuple(count.predicate for count in self.subjects if count.subjects == 0)

    def lines(self) -> list[str]:
        lines: list[str] = []
        for finding in self.findings:
            lines.append(
                f'{finding.predicate}: {finding.scenario}: {finding.subject}: '
                f'expected {finding.expected}, observed {finding.observed} '
                f'[promises: {", ".join(finding.promises)}]'
            )
            for item in finding.evidence:
                lines.append(f'  evidence: {item}')
        return lines


def by_scenario(records: tuple[Record, ...]) -> dict[str, list[Record]]:
    result: dict[str, list[Record]] = defaultdict(list)
    for record in records:
        result[record.scenario].append(record)
    return result


def evidence(record: Record) -> str:
    """The evidence line of a record: its source, its order and its facts."""
    detail = record.detail
    values = dataclasses.asdict(detail)
    facts = ', '.join(f'{key}={value!r}' for key, value in values.items() if value is not None)
    return f'{record.source.value}#{record.source_order} {type(detail).__name__}({facts})'


ID_FIELDS: Final[frozenset[str]] = frozenset({
    'run_id', 'task_run_id', 'operation_key', 'key', 'label', 'signal_id', 'linked_run', 'child',
})
"""The fields whose texts name a subject: runs, operation keys, business keys, labels and signal ids. Each is unique in
one history of a long run (the keys and labels are `<caller>-<sequence>`)."""


def record_ids(record: Record) -> frozenset[str]:
    """The subject ids of one record: its id fields, and `op:<n>` for the call it is or repeats."""
    ids: set[str] = set()
    for name, value in dataclasses.asdict(record.detail).items():
        if name in ID_FIELDS and isinstance(value, str):
            ids.add(value)
        elif name in ('op_id', 'repeats_op') and isinstance(value, int):
            ids.add(f'op:{value}')
    return frozenset(ids)


def _at_ns(record: Record) -> int | None:
    value = getattr(record.detail, 'at_ns', None)
    return value if isinstance(value, int) else None


def _setting_records(related: list[Record], items: list[Record]) -> list[Record]:
    """The faults that overlap the time of `related`, the workers of its attempts, the policies and the closing record."""
    times = [at for record in related if (at := _at_ns(record)) is not None]
    workers = {record.detail.worker for record in related if isinstance(record.detail, AttemptFact)}
    names = {
        record.detail.name for record in items
        if isinstance(record.detail, WorkerStarted) and record.detail.worker_id in workers
    }
    chosen: list[Record] = []
    for record in items:
        match record.detail:
            case FaultFired(started_ns=started, ended_ns=ended):
                if times and started <= max(times) and ended >= min(times):
                    chosen.append(record)
            case FaultNotFired() | RepeatInvoked():
                pass
            case WorkerStarted(name=name) | WorkerKilled(name=name) | WorkerExited(name=name):
                if name in names:
                    chosen.append(record)
            case TaskPolicy() | HistoryClosed():
                chosen.append(record)
            case _:
                pass
    return chosen


def slice_of(finding: Finding, records: tuple[Record, ...]) -> tuple[Record, ...]:
    """The records of the history that are about the subject of `finding` (module docstring), in history order."""
    items = [record for record in records if record.scenario == finding.scenario]
    wanted = set(finding.evidence)
    ids_of = [record_ids(record) for record in items]
    seeds = {index for index, record in enumerate(items) if evidence(record) in wanted}
    first_ids = {name for index in seeds for name in ids_of[index]}
    near = {index for index, names in enumerate(ids_of) if names & first_ids}
    second_ids = first_ids | {name for index in near for name in ids_of[index]}
    related = seeds | {index for index, names in enumerate(ids_of) if names & second_ids}
    settings = {id(record) for record in _setting_records([items[index] for index in related], items)}
    return tuple(record for index, record in enumerate(items) if index in related or id(record) in settings)
