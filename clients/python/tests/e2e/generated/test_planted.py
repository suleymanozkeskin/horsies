# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Package 6 check: the layer must be able to fail (design 7). A product-like fault is planted in the bodies of the palette: a
queued task applies its effect twice on its second attempt. The landing set must find it, the shrinker must reduce the case
to a few statements, and without the fault the shrunk case does not show the planted finding (it passes, or it shows only
findings that an open corpus entry knows). Runs on the test runtime and needs the test database.
"""

from __future__ import annotations

import datetime
from typing import Final

import perennial
import pytest
from tests.e2e.generated import tasks
from tests.e2e.generated.case import Case, Durable, Graph
from tests.e2e.generated.corpus import load_corpus
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.moves import case_size
from tests.e2e.generated.palette_types import GenError, WorkIn, WorkOut
from tests.e2e.generated.runner import Failed, KnownFindings, NewFindings, NotObserved, Passed, classify, judge_case, signatures_after_running
from tests.e2e.generated.sets import load_sets, seeds_of
from tests.e2e.generated.shrink import ByCaseSize, Shrunk, shrink
from tests.e2e.generated.validate import iter_runs
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import facts_of

PLANTED_ATTEMPT: Final = 2
STATEMENTS_AT_MOST: Final = 3
"""The brief of package 6: the planted bug shrinks to at most three statements."""


def plant_double_effect(monkeypatch: pytest.MonkeyPatch) -> None:
    """From now on a queued palette task that completes on attempt 2 applies its effect a second time."""
    original_async = tasks.async_body
    original_blocking = tasks.blocking_body

    async def async_twice(attempt: perennial.AsyncAttempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
        result = await original_async(attempt, value)
        if attempt.number == PLANTED_ATTEMPT and isinstance(result, perennial.Ok):
            await ledger.apply_effect_async(value.step_kind, value.path, facts_of(attempt))
        return result

    def blocking_twice(attempt: perennial.Attempt, value: WorkIn) -> perennial.TaskResult[WorkOut, GenError]:
        result = original_blocking(attempt, value)
        if attempt.number == PLANTED_ATTEMPT and isinstance(result, perennial.Ok):
            ledger.apply_effect(value.step_kind, value.path, facts_of(attempt))
        return result

    monkeypatch.setattr(tasks, 'async_body', async_twice)
    monkeypatch.setattr(tasks, 'blocking_body', blocking_twice)


def statements_of(case: Case) -> int:
    """Statements of durable runs plus nodes of graphs, over the whole tree."""
    total = 0
    for run, _ in iter_runs(case.program):
        match run:
            case Durable(body=body):
                total += len(body)
            case Graph(nodes=nodes):
                total += len(nodes)
    return total


async def first_new_effect_finding(seeds: tuple[int, ...]) -> tuple[Case, int]:
    """The first case of `seeds` that fails with a finding of `effects_once` that no open corpus entry knows, and how many
    cases ran up to it."""
    corpus = load_corpus()
    for ran, seed in enumerate(seeds, start=1):
        case = generate(seed)
        judged = await judge_case(case)
        if isinstance(judged, Failed) and isinstance(classify(judged.signatures, corpus), NewFindings):
            if any(s.invariant == 'effects_once' for s in judged.signatures):
                return case, ran
    raise AssertionError(f'the landing set of {len(seeds)} seeds did not find the planted fault')


@pytest.mark.asyncio
async def test_a_planted_double_effect_is_found_by_the_landing_set_and_shrinks_to_a_few_statements(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = seeds_of(load_sets()['landing'], datetime.date.today())
    corpus = load_corpus()
    plant_double_effect(monkeypatch)
    case, ran = await first_new_effect_finding(landing)
    print(f'planted fault found by seed {case.seed} after {ran} of {len(landing)} landing cases')
    seen = await signatures_after_running(case)
    target = next(s for s in seen if s.invariant == 'effects_once')
    result = await shrink(case, target, signatures_after_running, ByCaseSize())
    assert isinstance(result, Shrunk), result
    print(f'shrunk: size {result.size_before} -> {result.size_after}, {result.runs} runs, {statements_of(result.case)} statements')
    print(listing(result.case))
    assert result.stop == 'fixed_point'
    assert statements_of(result.case) <= STATEMENTS_AT_MOST
    assert case_size(result.case) < case_size(case)
    assert target in await signatures_after_running(result.case)
    monkeypatch.undo()
    judged = await judge_case(result.case)
    match judged:
        case Passed():
            pass
        case Failed(signatures=signatures):
            assert target not in signatures, 'the shrunk case must not show the planted finding without the planted fault'
            assert isinstance(classify(signatures, corpus), KnownFindings), 'without the fault only findings of the open corpus remain'
        case NotObserved():
            raise AssertionError('the shrunk case was not observed without the planted fault')
