"""The findings of the history predicates, the promises that each predicate checks, and the slice of a finding.

A finding names its predicate; `PREDICATE_SOURCES` names the promise ids (`spec/model/promises.toml`) and the claim ids
(`spec/model/guarantees.toml`) of each predicate, so a broken predicate points at a promise.

The slice of a finding is the part of the history about its subject: the records of its evidence and every record that
shares an id with them, directly or through other records (a run brings its calls, its repeats, its attempts, its body
starts, its effects, its steps and its signals; the workers are no ids, so one run does not bring the whole history). A
long-run history adds the faults of the time of the slice, the workers that held its attempts and wake-ups, the retry
policies and its closing record. The checker runs on a slice alone as on a whole history.
"""

from __future__ import annotations

import dataclasses
from collections import defaultdict
from dataclasses import dataclass
from typing import Final

from tests.e2e.history.form import (
    AttemptFact,
    FaultFired,
    HistoryClosed,
    Record,
    RunSeenEnded,
    TaskPolicy,
    WakeUpEnd,
    WorkerExited,
    WorkerKilled,
    WorkerLeftChildren,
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
    'children_end_with_worker': PredicateSource(('L11',), ('parent-death',)),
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
    """The setting around `related`: the faults from its first record on, up to the first sighting of an end of it (to
    the end of the history when none was seen), the workers that held its attempts or its wake-ups, the policies and the
    closing record."""
    times = [at for record in related if (at := _at_ns(record)) is not None]
    ends = [record.detail.at_ns for record in related if isinstance(record.detail, RunSeenEnded)]
    start, stop = (min(times), min(ends) if ends else None) if times else (None, None)
    workers = {
        record.detail.worker for record in related if isinstance(record.detail, AttemptFact | WakeUpEnd)
    }
    names = {
        record.detail.name for record in items
        if isinstance(record.detail, WorkerStarted) and record.detail.worker_id in workers
    }
    chosen: list[Record] = []
    for record in items:
        match record.detail:
            case FaultFired(started_ns=started, ended_ns=ended):
                if start is not None and ended >= start and (stop is None or started <= stop):
                    chosen.append(record)
            case WorkerStarted(name=name) | WorkerKilled(name=name) | WorkerExited(name=name) | WorkerLeftChildren(name=name):
                if name in names:
                    chosen.append(record)
            case TaskPolicy() | HistoryClosed():
                chosen.append(record)
            case _:
                pass
    return chosen


def _components(ids_of: list[frozenset[str]]) -> dict[str, str]:
    """The root of the component of each id: two ids are in one component when one record holds both (union-find)."""
    parent: dict[str, str] = {}

    def root(name: str) -> str:
        parent.setdefault(name, name)
        while parent[name] != name:
            parent[name] = parent[parent[name]]
            name = parent[name]
        return name

    for names in ids_of:
        ordered = sorted(names)
        for name in ordered:
            root(name)
        for other in ordered[1:]:
            parent[root(other)] = root(ordered[0])
    return {name: root(name) for name in parent}


def slice_of(finding: Finding, records: tuple[Record, ...]) -> tuple[Record, ...]:
    """The records of the history that are about the subject of `finding` (module docstring), in history order: every
    record that shares an id, directly or through other records, with a record of its evidence."""
    items = [record for record in records if record.scenario == finding.scenario]
    wanted = set(finding.evidence)
    ids_of = [record_ids(record) for record in items]
    components = _components(ids_of)
    seeds = {index for index, record in enumerate(items) if evidence(record) in wanted}
    roots = {components[name] for index in seeds for name in ids_of[index]}
    related = seeds | {index for index, names in enumerate(ids_of) if any(components[name] in roots for name in names)}
    settings = {id(record) for record in _setting_records([items[index] for index in related], items)}
    return tuple(record for index, record in enumerate(items) if index in related or id(record) in settings)
