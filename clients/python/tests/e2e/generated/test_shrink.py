"""Package 6 checks: the moves and the shrinker loop, on a reproducer that is a plain function (no database, no build).

The reproducers here are predicates over the case text: they stand in for an engine that fails on one pattern. The shrinker
with a real engine is in `test_planted.py` and in the corpus.
"""

from __future__ import annotations

import dataclasses

import pytest
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import (
    AllOf,
    Case,
    Durable,
    Event,
    Fault,
    Graph,
    GraphEnd,
    JoinNode,
    Ref,
    ReturnOk,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    SendSignal,
    StartChild,
    StartStep,
    TaskNode,
    WaitAll,
    WaitFirst,
    Work,
    OnFailContinue,
    PendingMember,
)
from tests.e2e.generated.generate import generate
from tests.e2e.generated.moves import body_without, candidates, case_size, graph_without, prune_events
from tests.e2e.generated.shrink import AtMost, ByCaseSize, Moves, NoRunsLimit, NotReproducible, Shrunk, shrink, shrink_with
from tests.e2e.generated.signature import Signature
from tests.e2e.generated.validate import iter_runs, validate, works_of

TARGET = Signature('effects_once', 'repeated effects', None, None)
OTHER = Signature('model_end', 'PATH', None, '/code')


def work(path: str, script: tuple[object, ...] = (ScriptOk(),), task: str = 'gen_task_none') -> Work:
    return Work(path=path, palette_task=task, script=script)  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case


def has_declared_error_script(case: Case) -> bool:
    return any(
        isinstance(b, ScriptDeclaredError) for run, _ in iter_runs(case.program) for w in works_of(run) for b in w.script
    )


async def fails_when(case: Case, predicate: object) -> tuple[Signature, ...]:  # SAFETY: `predicate` is a callable of the test, of any shape that takes a case; the assert below checks that it is callable
    assert callable(predicate)
    return (TARGET,) if predicate(case) else ()


async def always_target(case: Case) -> tuple[Signature, ...]:
    return (TARGET,)


async def when_declared_error(case: Case) -> tuple[Signature, ...]:
    return (TARGET,) if has_declared_error_script(case) else ()


def seed_with_declared_error_and_size(minimum: int) -> Case:
    for seed in range(1, 400):
        case = generate(seed)
        if has_declared_error_script(case) and case_size(case) >= minimum:
            return case
    raise AssertionError('no generated case has a declared error script')


# --- moves ---------------------------------------------------------------------------------------------------------


def test_removing_a_started_step_drops_its_label_from_the_waits_and_drops_a_wait_with_no_label_left() -> None:
    body = (
        StartStep('a', work('r.s0')),
        StartStep('b', work('r.s1')),
        WaitAll(('a', 'b')),
        WaitFirst((PendingMember('a'),), 2),
    )
    assert body_without(body, frozenset({0})) == (StartStep('b', work('r.s1')), WaitAll(('b',)))
    assert body_without(body, frozenset({0, 1})) == ()


def test_removing_a_graph_node_removes_the_join_nodes_that_lose_every_member_and_keeps_the_quorum_within_its_members() -> None:
    nodes = (
        TaskNode('a', work('r.a'), None, ()),
        TaskNode('b', work('r.b'), AllOf((Ref('a', False),)), ()),
        JoinNode('j', AllOf((Ref('a', False),))),
        TaskNode('c', work('r.c'), None, ()),
    )
    graph = Graph('r', nodes, GraphEnd('c', AllOf((Ref('c', False), Ref('j', False)))))
    smaller = graph_without(graph, 'a')
    assert smaller is not None
    assert [n.id for n in smaller.nodes] == ['b', 'c']
    assert smaller.nodes[0].waits_for is None  # type: ignore[union-attr]  # SAFETY: `nodes[0]` is a node class of the case; the checker does not know its class here
    assert smaller.end.completes_when == AllOf((Ref('c', False),))


def test_a_removed_child_run_takes_the_events_to_it_along() -> None:
    child = Durable('r.c0', 1, (), ReturnOk())
    program = Durable('r', 1, (StartChild('k', child, 'CANCEL'),), ReturnOk())
    event = Event(1, SendSignal('r.c0', 'GenNote', 'p', None, None))
    case = Case(1, '0000000000000001', 'test_runtime', 'isolated', program, (event,), ())
    assert prune_events(case) == case
    smaller = dataclasses.replace(case, program=Durable('r', 1, (), ReturnOk()))
    assert prune_events(smaller).events == ()


def test_every_candidate_is_valid_smaller_and_new_on_sixty_seeds() -> None:
    total = 0
    for seed in range(1, 61):
        case = generate(seed)
        size = case_size(case)
        seen: set[Case] = set()
        for candidate in candidates(case):
            total += 1
            assert validate(candidate) == (), f'seed {seed}'
            assert case_size(candidate) < size, f'seed {seed}'
            assert candidate != case and candidate not in seen
            seen.add(candidate)
    assert total > 500


def test_each_move_class_gives_a_candidate_on_a_case_that_has_its_target() -> None:
    child = Durable('r.c1.c0', 1, (RunStep('queued', work('r.c1.c0.s0'), OnFailContinue()),), ReturnOk())
    program = Durable(
        'r',
        1,
        (
            StartStep('a', work('r.s0', (ScriptDeclaredError('ERR_A'), ScriptOk()), 'gen_task_declared')),
            RunChild(Durable('r.c1', 1, (RunChild(child, OnFailContinue()),), ReturnOk()), OnFailContinue()),
            WaitAll(('a',)),
        ),
        ReturnOk(),
    )
    case = Case(
        GEN_VERSION, '0000000000000002', 'test_runtime', 'shared_async', program,
        (Event(3, SendSignal('r', 'GenNote', 'p', None, 'd')),),
        (Fault(4, 'AFTER_END_COMMIT'),),
    )
    assert validate(case) == ()
    found = list(candidates(case))
    assert any(not c.faults for c in found), 'remove a fault'
    assert any(c.faults and c.faults[0].step_index < 4 for c in found), 'move a fault earlier'
    assert any(c.faults and c.faults[0].point != 'AFTER_END_COMMIT' for c in found), 'an earlier crash point'
    assert any(not c.events for c in found), 'remove an event'
    assert any(c.events and c.events[0].window < 3 for c in found), 'an earlier window'
    assert any(c.events and isinstance(c.events[0].kind, SendSignal) and c.events[0].kind.dedup_key is None for c in found), 'drop the dedup key'
    assert any(len(list(iter_runs(c.program))) < 3 for c in found), 'remove or hoist a child'
    assert any(c.mode == 'isolated' for c in found), 'the mode'
    assert any(isinstance(c.program, Durable) and len(c.program.body) == 2 for c in found), 'remove a statement'
    scripts = [w.script for c in found for run, _ in iter_runs(c.program) for w in works_of(run) if w.path == 'r.s0']
    assert (ScriptOk(),) in scripts and (ScriptDeclaredError('ERR_A'),) in scripts, 'the script to [ok] and one shorter'
    assert any(w.palette_task == 'gen_task_none' for c in found for run, _ in iter_runs(c.program) for w in works_of(run))


# --- the loop ------------------------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_case_that_does_not_show_the_target_is_not_reproducible_and_runs_once() -> None:
    runs: list[Case] = []

    async def nothing(case: Case) -> tuple[Signature, ...]:
        runs.append(case)
        return (OTHER,)

    result = await shrink(generate(3), TARGET, nothing, ByCaseSize())
    assert result == NotReproducible((OTHER,))
    assert len(runs) == 1


@pytest.mark.asyncio
async def test_a_failure_that_always_shows_shrinks_to_a_case_with_no_candidate_inside_the_bound() -> None:
    case = generate(8)
    result = await shrink(case, TARGET, always_target, ByCaseSize())
    assert isinstance(result, Shrunk)
    assert result.stop == 'fixed_point'
    assert list(candidates(result.case)) == []
    assert result.size_after < result.size_before
    assert result.runs <= (case_size(case) + 1) * len(list(candidates(case)))


@pytest.mark.asyncio
async def test_a_failure_that_needs_one_pattern_shrinks_to_that_pattern_alone() -> None:
    case = seed_with_declared_error_and_size(120)
    result = await shrink(case, TARGET, when_declared_error, ByCaseSize())
    assert isinstance(result, Shrunk)
    runs = list(iter_runs(result.case.program))
    assert sum(len(works_of(run)) for run, _ in runs) == 1
    assert all(not has_declared_error_script(smaller) for smaller in candidates(result.case)), 'the result is 1-minimal'
    assert result.case.events == () and result.case.faults == ()
    assert has_declared_error_script(result.case)


@pytest.mark.asyncio
async def test_a_smaller_case_that_shows_another_signature_is_never_taken() -> None:
    case = generate(8)
    original = case

    async def slides(candidate: Case) -> tuple[Signature, ...]:
        return (TARGET,) if candidate == original else (OTHER,)

    result = await shrink(case, TARGET, slides, ByCaseSize())
    assert isinstance(result, Shrunk)
    assert result.case == original and result.size_after == result.size_before


@pytest.mark.asyncio
async def test_the_runs_limit_of_the_caller_stops_the_shrink_with_the_smallest_case_found() -> None:
    result = await shrink(seed_with_declared_error_and_size(120), TARGET, always_target, AtMost(2))
    assert isinstance(result, Shrunk)
    assert result.stop == 'runs_limit' and result.runs == 2
    assert result.size_after < result.size_before


@pytest.mark.asyncio
async def test_no_limit_runs_until_no_candidate_is_left() -> None:
    result = await shrink(generate(2), TARGET, always_target, NoRunsLimit())
    assert isinstance(result, Shrunk) and result.stop == 'fixed_point'


NUMBER_MOVES: Moves[int] = Moves(candidates=lambda number: (number // 2, number - 1) if number > 0 else (), size=lambda number: number)
"""A search space of whole numbers: half of the number, then one less. Each candidate is smaller than its case."""


@pytest.mark.asyncio
async def test_a_shrink_with_moves_of_its_own_finds_the_smallest_case_that_shows_the_target() -> None:
    async def from_seven(number: int) -> tuple[str, ...]:
        return ('target',) if number >= 7 else ('other',)

    result = await shrink_with(100, 'target', from_seven, NoRunsLimit(), NUMBER_MOVES)
    assert isinstance(result, Shrunk)
    assert (result.case, result.size_before, result.size_after, result.stop) == (7, 100, 7, 'fixed_point')


@pytest.mark.asyncio
async def test_a_shrink_with_moves_of_its_own_counts_its_runs_by_case_size() -> None:
    async def always(number: int) -> tuple[str, ...]:
        return ('target',)

    result = await shrink_with(3, 'target', always, ByCaseSize(), NUMBER_MOVES)
    assert isinstance(result, Shrunk)
    # ByCaseSize of 3: (3 + 1) * 2 candidates = 8 runs at most; 3 -> 1 -> 0 takes 3 runs and no candidate of 0 is left.
    assert (result.case, result.runs, result.stop) == (0, 3, 'fixed_point')


@pytest.mark.asyncio
async def test_a_move_that_gives_a_candidate_no_smaller_than_its_case_is_a_defect_of_the_moves() -> None:
    growing: Moves[int] = Moves(candidates=lambda number: (number + 1,), size=lambda number: number)

    async def always(number: int) -> tuple[str, ...]:
        return ('target',)

    with pytest.raises(AssertionError, match='smaller than its case'):
        await shrink_with(3, 'target', always, NoRunsLimit(), growing)


def test_a_runs_limit_below_one_run_is_refused() -> None:
    with pytest.raises(AssertionError, match='at least 1 run'):
        AtMost(0)
