"""A seat stays held until its body ended or its child process is gone: every case of how a body ends, on live workers.

All cases run once, beside each other, for the whole file. Each test then reads what its case did."""

from __future__ import annotations

import asyncio
from typing import Final

import pytest

from tests.e2e.body_ends_cases import Case, Then, cases_of_this_client
from tests.e2e.body_ends_programs import Crew
from tests.e2e.body_ends_runner import NotSeen, Shown, show_all

CASES: Final[tuple[Case, ...]] = cases_of_this_client()


@pytest.fixture(scope='module')
def shown(tmp_path_factory: pytest.TempPathFactory) -> Shown:
    return asyncio.run(show_all(CASES, tmp_path_factory.mktemp('body_ends')))


@pytest.mark.e2e
@pytest.mark.parametrize('case', CASES, ids=[case.id for case in CASES])
def test_no_body_starts_beside_one_that_still_runs_and_the_first_one_ends_as_its_case_says(shown: Shown, case: Case) -> None:
    sight = shown.sights[case.id]
    assert not isinstance(sight, NotSeen), sight.why
    side_by_side = shown.side_by_side_in(case)
    # guarantee: X12
    assert side_by_side == [], '\n'.join(map(str, side_by_side))
    # guarantee: R16
    assert sight.first_end == case.end, sight
    bodies = list(map(str, shown.bodies_of(case)))
    match case.then:
        case Then.NOTHING:
            assert len(bodies) == 1, bodies
            assert sight.end == case.end, sight
        case Then.RETRY:
            assert len(bodies) == 2, bodies
            assert sight.end == 'COMPLETED', sight
        case Then.NEXT_WAKE_UP:
            assert len(bodies) > 1, bodies
            assert sight.end == 'COMPLETED', sight
    assert sight.child is case.child, sight


@pytest.mark.e2e
def test_no_seat_takes_a_run_while_a_body_still_runs_on_it(shown: Shown) -> None:
    """Each child of these workers has one seat, and short runs come to the free seats all the time."""
    assert shown.on_one_seat == [], '\n'.join(map(str, shown.on_one_seat))


@pytest.mark.e2e
@pytest.mark.parametrize('crew', list(Crew), ids=[crew.value.lower() for crew in Crew])
def test_a_worker_has_a_child_for_each_seat_after_its_cases_and_leaves_none_behind(shown: Shown, crew: Crew) -> None:
    assert shown.crews[crew] == ''
