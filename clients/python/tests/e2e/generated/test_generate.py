"""Checks of the case text, the stream and the generator."""

from __future__ import annotations

import dataclasses
import json
import typing
from collections import Counter
from collections.abc import Callable
from typing import Final

import pytest

from tests.e2e.generated import bounds
from tests.e2e.generated.case import (
    Send,
    SendSignal,
    StartRun,
    Case,
    CaseTextError,
    Durable,
    Graph,
    JoinNode,
    RunChild,
    RunStep,
    canonical_json,
    case_hash,
    parse_case,
    seed_text,
    seed_value,
)
from tests.e2e.generated.generate import GeneratorDefect, generate
from tests.e2e.generated.palette_spec import ALL_PALETTE_TASKS, CRASH_POINTS, check_spec_bounds
from tests.e2e.generated.rng import Rng, SplitMix64
from tests.e2e.generated.validate import iter_runs, validate, worst_length, works_of

SEEDS_FOR_BOUNDS: Final[int] = 10_000
SEEDS_FOR_PRODUCTIONS: Final[int] = 4_000

# Source: the reference SplitMix64 of Vigna (prng.di.unimi.it/splitmix64.c), seed 0. Independent of this code.
REFERENCE_SEED_0: Final[tuple[int, ...]] = (0xE220A8397B1DCDAF, 0x6E789E6AA1B965F4, 0x06C45D188009454F)
# The widely cited first outputs for seed 1234567 (Java `SplittableRandom` family of tests).
REFERENCE_SEED_1234567: Final[tuple[int, ...]] = (
    6457827717110365317,
    3203168211198807973,
    9817491932198370423,
    4593380528125082431,
    16408922859458223821,
)

# Pinned hashes of seeds 1 to 5: a change of the generator shows here. Bump `GEN_VERSION` and these together.
# The values come from the first complete run of this generator (a tripwire, not an oracle).
EXPECTED_HASHES: Final[tuple[str, ...]] = (
    '794ab53c009abff6',
    '7135c0d6577fe922',
    '7416ffc49f73453e',
    '2815efa1f0eab123',
    'd41e3a8507ddceb9',
)
"""Generator version 8. Pinned hashes of seeds 1 to 5."""


def test_splitmix64_matches_the_reference_vectors() -> None:
    stream = SplitMix64(0)
    assert tuple(stream.next_u64() for _ in range(3)) == REFERENCE_SEED_0
    other = SplitMix64(1234567)
    assert tuple(other.next_u64() for _ in range(5)) == REFERENCE_SEED_1234567


def test_below_stays_inside_its_bound_and_counts_the_site() -> None:
    rng = Rng(7)
    draws = [rng.below('probe', 5) for _ in range(500)]
    assert set(draws) == {0, 1, 2, 3, 4}
    assert rng.counts[('probe', 'draw')] == 500


def test_pick_text_refuses_weights_without_a_choice() -> None:
    with pytest.raises(AssertionError):
        Rng(1).pick_text('probe', {'a': 0, 'b': 0})


def test_pick_text_never_gives_a_zero_weight_key() -> None:
    rng = Rng(3)
    picks = {rng.pick_text('probe', {'a': 0, 'b': 1, 'c': 2}) for _ in range(300)}
    assert picks == {'b', 'c'}


def test_text_is_stable_per_seed() -> None:
    for seed in (0, 1, 99, 2**64 - 1):
        assert canonical_json(generate(seed)) == canonical_json(generate(seed))


def test_five_seeds_have_their_pinned_hash() -> None:
    seeds = (1, 2, 3, 4, 5)
    assert tuple(case_hash(generate(seed)) for seed in seeds) == EXPECTED_HASHES


def test_every_case_is_valid_and_round_trips() -> None:
    for seed in range(SEEDS_FOR_BOUNDS):
        case = generate(seed)
        assert validate(case) == (), f'seed {seed}'
        text = canonical_json(case)
        assert text.isascii()
        assert parse_case(text) == case, f'seed {seed}'
        assert canonical_json(parse_case(text)) == text


def test_every_bound_is_held_over_many_seeds() -> None:
    most: Counter[str] = Counter()
    for seed in range(SEEDS_FOR_BOUNDS):
        case = generate(seed)
        runs = list(iter_runs(case.program))
        total = len(runs) + sum(len(works_of(run)) for run, _ in runs)
        most['runs'] = max(most['runs'], total)
        most['depth'] = max(most['depth'], max(depth for _, depth in runs))
        most['events'] = max(most['events'], len(case.events))
        most['faults'] = max(most['faults'], len(case.faults))
        most['worst'] = max(most['worst'], worst_length(case.program))
        for run, _ in runs:
            match run:
                case Durable(body=body):
                    most['statements'] = max(most['statements'], len(body))
                case Graph(nodes=nodes):
                    most['nodes'] = max(most['nodes'], len(nodes))
    assert most['runs'] <= bounds.MAX_RUNS
    assert most['depth'] <= bounds.ENGINE_RUN_DEPTH_LIMIT
    assert most['events'] <= bounds.MAX_EVENTS
    assert most['faults'] <= bounds.MAX_FAULTS
    assert most['worst'] <= bounds.LAST_WINDOW
    assert most['statements'] <= bounds.MAX_STATEMENTS
    assert most['nodes'] <= bounds.MAX_GRAPH_NODES
    print('largest values seen:', dict(most))


def _walk(value: object, counts: Counter[str]) -> None:  # SAFETY: the value is a case value of any type; the function walks the fields of a dataclass and the members of a tuple
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        counts[type(value).__name__] += 1
        for field in dataclasses.fields(value):
            _walk(getattr(value, field.name), counts)
            if field.name in ('palette_task', 'kind', 'point', 'signal', 'at_parent_end', 'limit', 'mode', 'keep', 'hook'):
                counts[f'{field.name}={getattr(value, field.name)}'] += 1
    elif isinstance(value, tuple):
        items: tuple[object, ...] = typing.cast('tuple[object, ...]', value)  # SAFETY: the isinstance check above proves a tuple; the members are case values of any type
        for item in items:
            _walk(item, counts)


SEND_SHAPES: Final[tuple[str, ...]] = (
    'unkeyed', 'keyed', 'replay', 'conflict', 'refuse_task', 'wait_task', 'start_unkeyed', 'start_keyed', 'start_replay', 'start_conflict',
)


def _count_send_shapes(case: Case, shapes: Counter[str]) -> None:
    for run, _ in iter_runs(case.program):
        if not isinstance(run, Durable):
            continue
        first: dict[str, Send | StartRun] = {}
        for stmt in run.body:
            if not isinstance(stmt, (Send, StartRun)):
                continue
            prefix = '' if isinstance(stmt, Send) else 'start_'
            shapes[prefix + ('unkeyed' if stmt.key is None else 'keyed')] += 1
            if isinstance(stmt, Send):
                shapes[{'gen_task_refuse': 'refuse_task', 'gen_task_wait': 'wait_task'}.get(stmt.work.palette_task, 'other_task')] += 1
            if stmt.key is not None:
                if stmt.key.text in first:
                    earlier = first[stmt.key.text]
                    same = earlier == stmt
                    shapes[prefix + ('replay' if same else 'conflict')] += 1
                else:
                    first[stmt.key.text] = stmt


def test_every_production_is_reachable_and_counts_are_printed() -> None:
    counts: Counter[str] = Counter()
    chain = 0
    duplicates = 0
    send_shapes: Counter[str] = Counter()
    for seed in range(SEEDS_FOR_PRODUCTIONS):
        case = generate(seed)
        _walk(case, counts)
        _count_send_shapes(case, send_shapes)
        if max(depth for _, depth in iter_runs(case.program)) == bounds.ENGINE_RUN_DEPTH_LIMIT:
            chain += 1
        keys = [(e.kind.path, e.kind.signal, e.kind.dedup_key) for e in case.events if isinstance(e.kind, SendSignal) and e.kind.dedup_key is not None]
        duplicates += len(keys) - len(set(keys))
    wanted = [
        'Durable', 'Graph', 'RunStep', 'StartStep', 'StartStepList', 'RunChild', 'StartChild', 'WaitFirst', 'WaitAll',
        'WaitAllList', 'StopSteps', 'Sleep', 'TaskNode', 'ChildNode', 'SignalWaitNode', 'SleepNode', 'JoinNode',
        'AllOf', 'AnyOf', 'QuorumOf', 'ValueOf', 'OutcomeOf', 'PendingMember', 'ArrivalMember', 'ScriptOk',
        'ScriptDeclaredError', 'ScriptRaises', 'OnFailContinue', 'OnFailReturnErr', 'OnFailReturnOutcome', 'ReturnOk',
        'ReturnErr', 'SendSignal', 'Fault', 'Publish', 'Read', 'Record', 'CancelRun', 'Send', 'SendKey', 'StartRun', 'BodyRaises',
        'kind=queued', 'kind=inline', 'kind=database', 'at_parent_end=CANCEL', 'at_parent_end=KEEP_RUNNING',
        'limit=per_creating_run', 'limit=none', 'keep=forever', 'keep=long', 'signal=GenNote', 'signal=GenTight', 'signal=GenAsk',
        'mode=isolated', 'mode=shared_async', 'mode=shared_thread', 'mode=mixed',
        'MoveToVersion', 'NewSegment', 'KeyedSendRoot', 'hook=True',
        *(f'palette_task={task}' for task in ALL_PALETTE_TASKS if task != 'gen_hook_task'),
        *(f'point={point}' for point in CRASH_POINTS),
    ]
    missing = [name for name in wanted if counts[name] == 0]
    assert missing == [], f'productions never made in {SEEDS_FOR_PRODUCTIONS} seeds: {missing}'
    assert chain >= 1, 'the depth-limit chain never appeared'
    assert duplicates >= 1, 'no duplicate dedup key was made'
    assert [shape for shape in SEND_SHAPES if send_shapes[shape] == 0] == [], f'send shapes never made: {send_shapes}'
    print('production counts:', dict(sorted(counts.items())))
    print('depth-limit chains:', chain, 'duplicate dedup keys:', duplicates)


def test_ended_and_plain_refs_both_appear() -> None:
    seen: set[bool] = set()
    for seed in range(600):
        program = generate(seed).program
        if isinstance(program, Graph):
            for node in program.nodes:
                join = getattr(node, 'waits_for', None)
                if join is not None:
                    seen.update(ref.ended for ref in join.refs)
    assert seen == {True, False}


def test_a_chain_has_the_engine_depth_limit() -> None:
    seed = next(s for s in range(5000) if max(d for _, d in iter_runs(generate(s).program)) > bounds.MAX_RUN_DEPTH)
    case = generate(seed)
    assert max(d for _, d in iter_runs(case.program)) == bounds.ENGINE_RUN_DEPTH_LIMIT
    assert isinstance(case.program, Durable)
    assert isinstance(case.program.body[0], RunChild)


def test_palette_retry_attempts_stay_inside_the_bound() -> None:
    check_spec_bounds()


# --- the layer must be able to fail: each rule family catches a planted defect -----------------------------


def _first_case(predicate: Callable[[Case], bool]) -> Case:
    for seed in range(5000):
        case = generate(seed)
        if predicate(case):
            return case
    raise AssertionError('no seed matched')


def _replace_run_step(case: Case, **changes: object) -> Case:
    assert isinstance(case.program, Durable)
    index = next(i for i, s in enumerate(case.program.body) if isinstance(s, RunStep))
    stmt = case.program.body[index]
    assert isinstance(stmt, RunStep)
    work = dataclasses.replace(stmt.work, **changes)
    body = (*case.program.body[:index], dataclasses.replace(stmt, work=work), *case.program.body[index + 1 :])
    return dataclasses.replace(case, program=dataclasses.replace(case.program, body=body))


def _durable_with_run_step(case: Case) -> bool:
    return isinstance(case.program, Durable) and any(isinstance(s, RunStep) for s in case.program.body)


def test_validate_catches_an_unknown_error_code() -> None:
    from tests.e2e.generated.case import ScriptDeclaredError

    case = _replace_run_step(_first_case(_durable_with_run_step), script=(ScriptDeclaredError('NOPE'),))
    assert {v.rule for v in validate(case)} == {'script'}


def test_validate_catches_a_task_that_does_not_fit_the_step_kind() -> None:
    case = _replace_run_step(_first_case(lambda c: _durable_with_run_step(c) and _kind(c) == 'queued'), palette_task='gen_db_step')
    assert 'step_kind' in {v.rule for v in validate(case)}


def _kind(case: Case) -> str:
    assert isinstance(case.program, Durable)
    stmt = next(s for s in case.program.body if isinstance(s, RunStep))
    return stmt.kind


def test_validate_catches_a_repeated_path() -> None:
    case = _first_case(lambda c: _durable_with_run_step(c) and isinstance(c.program, Durable))
    assert isinstance(case.program, Durable)
    stmt = next(s for s in case.program.body if isinstance(s, RunStep))
    twice = dataclasses.replace(case.program, body=(*case.program.body, stmt))
    assert 'path' in {v.rule for v in validate(dataclasses.replace(case, program=twice))}


def test_validate_catches_a_bad_header_and_a_bad_fault() -> None:
    case = generate(1)
    bad_seed = dataclasses.replace(case, seed='xyz')
    assert 'header' in {v.rule for v in validate(bad_seed)}
    from tests.e2e.generated.case import Fault

    bad_fault = dataclasses.replace(case, faults=(Fault(0, 'NOT_A_POINT'),))
    assert 'fault' in {v.rule for v in validate(bad_fault)}


def _has_other_sink(case: Case) -> bool:
    if not isinstance(case.program, Graph):
        return False
    graph = case.program
    depended: set[str] = set()
    for node in graph.nodes:
        join = node.join if isinstance(node, JoinNode) else node.waits_for
        if join is not None:
            depended.update(ref.node for ref in join.refs)
    return any(n.id not in depended and n.id != graph.end.output for n in graph.nodes)


def test_validate_catches_a_sink_left_out_of_the_end_join() -> None:
    from tests.e2e.generated.case import AllOf, GraphEnd, Ref

    case = _first_case(_has_other_sink)
    assert isinstance(case.program, Graph)
    end = GraphEnd(case.program.end.output, AllOf((Ref(case.program.end.output, False),)))
    changed = dataclasses.replace(case, program=dataclasses.replace(case.program, end=end))
    assert 'graph_end' in {v.rule for v in validate(changed)}


def test_a_generator_defect_names_its_seed() -> None:
    error = GeneratorDefect('00000000000000ff', validate(dataclasses.replace(generate(1), seed='bad')))
    assert '00000000000000ff' in str(error)


@dataclasses.dataclass(frozen=True)
class _ParseAccepted:
    pass


@dataclasses.dataclass(frozen=True)
class _ParseRefused:
    reason: str


def _parse_outcome(text: str) -> _ParseAccepted | _ParseRefused:
    try:
        parse_case(text)
    except CaseTextError as error:
        return _ParseRefused(reason=str(error))
    return _ParseAccepted()


def test_parse_refuses_floats_unknown_types_and_missing_keys() -> None:
    text = canonical_json(generate(2))
    assert isinstance(_parse_outcome(text.replace('"window":', '"window":1.5,"x":', 1)), _ParseRefused)
    data = json.loads(text)
    data['program']['t'] = 'Nope'
    assert isinstance(_parse_outcome(json.dumps(data)), _ParseRefused)
    del data['mode']
    data['program']['t'] = 'Durable'
    assert isinstance(_parse_outcome(json.dumps(data)), _ParseRefused)


@dataclasses.dataclass(frozen=True)
class _SeedAccepted:
    pass


@dataclasses.dataclass(frozen=True)
class _SeedRefused:
    reason: str


def _seed_outcome(seed: str) -> _SeedAccepted | _SeedRefused:
    try:
        seed_value(seed)
    except CaseTextError as error:
        return _SeedRefused(reason=str(error))
    return _SeedAccepted()


def test_seed_text_round_trips_and_refuses_bad_text() -> None:
    assert seed_value(seed_text(2**64 - 1)) == 2**64 - 1
    assert isinstance(_seed_outcome('ABC'), _SeedRefused)
    with pytest.raises(CaseTextError):
        seed_text(2**64)
