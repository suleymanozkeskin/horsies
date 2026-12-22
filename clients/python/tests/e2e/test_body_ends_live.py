"""A seat stays held until its body ended or its child process is gone: every case of how a body ends, on live workers.

All cases run once for the whole file, on six workers. Each test then reads what its case did."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from typing import Final

import pytest

from tests.e2e.body_ends_cases import BodyKind, Case, Then, cases_of_this_client, seat_of
from tests.e2e.body_ends_checks import (
    no_seat_was_free,
    nobody_wanted_the_seat,
    not_done_by,
    started_without_a_free_seat,
    written_after_the_end,
)
from tests.e2e.body_ends_lines import Body
from tests.e2e.body_ends_programs import Crew, seat_of_the_second_body
from tests.e2e.body_ends_runner import (
    CrewShown,
    EndComesFirst,
    EndedAt,
    NotSeen,
    Showing,
    Sight,
    WakeUpGoesOn,
    show_all,
    showings_of,
)

SHOWINGS: Final[tuple[Showing, ...]] = showings_of(cases_of_this_client())


@pytest.fixture(scope='module')
def shown(tmp_path_factory: pytest.TempPathFactory) -> Mapping[Crew, CrewShown]:
    return asyncio.run(show_all(SHOWINGS, tmp_path_factory.mktemp('body_ends')))


def _sight_of(shown: Mapping[Crew, CrewShown], showing: Showing) -> tuple[Sight, Sequence[Body]]:
    """What the case did, and its bodies in the order of their starts."""
    sight = shown[showing.crew].sights[showing.case.id]
    assert not isinstance(sight, NotSeen), sight.why
    return sight, shown[showing.crew].bodies_of(showing.case)


def _why_it_proves_nothing(shown: CrewShown, case: Case, first: Body) -> str:
    """An empty text when a body that starts too early would have been seen: another run had the place, or wanted it."""
    match shown.crew:
        case Crew.ONE_SEAT | Crew.TWO_SEATS:
            followers = shown.followers(seat_of(case.body))
            return nobody_wanted_the_seat(first, followers=followers, sent_at=shown.sent_at, child=case.child)
        case Crew.MAIN | Crew.SHORT_WAKE_UPS | Crew.DRAINS:
            return no_seat_was_free(first, followers=shown.followers(seat_of_the_second_body(case)))


@pytest.mark.e2e
@pytest.mark.parametrize('showing', SHOWINGS, ids=str)
def test_no_body_starts_beside_one_that_still_runs(shown: Mapping[Crew, CrewShown], showing: Showing) -> None:
    crew, case = shown[showing.crew], showing.case
    beside = [str(one) for one in (*crew.beside_their_own_run, *crew.without_a_free_seat) if one.is_fault_of(case.id)]
    # guarantee: X12
    assert beside == [], '\n'.join(beside)
    sight, (first, *_) = _sight_of(shown, showing)
    match sight.recorded:
        case EndedAt(at=ended_at):
            assert written_after_the_end(first, ended_at) == ''
        case EndComesFirst() | WakeUpGoesOn():
            pass
    assert not_done_by(first, case.does) == '', f'{first} did not do what its case says, so the case proves nothing'
    assert _why_it_proves_nothing(crew, case, first) == ''


@pytest.mark.e2e
@pytest.mark.parametrize('showing', SHOWINGS, ids=str)
def test_the_first_body_ends_as_its_case_says(shown: Mapping[Crew, CrewShown], showing: Showing) -> None:
    sight, bodies = _sight_of(shown, showing)
    case = showing.case
    numbers = [body.number for body in bodies]
    # guarantee: R16
    assert sight.first_end == case.end, sight
    match case.then:
        case Then.NOTHING:
            assert (numbers, sight.end) == ([1], case.end), sight
        case Then.RETRY:
            assert (numbers, sight.end) == ([1, 2], 'COMPLETED'), sight
        case Then.NEXT_WAKE_UP:
            assert numbers == list(range(1, len(numbers) + 1)) and len(numbers) > 1, numbers
            assert sight.end == 'COMPLETED', sight
        case Then.NEXT_WAKE_UP_WITH_NO_BODY:
            assert (numbers, sight.end) == ([1], 'CANCELLED'), sight
        case Then.SAME_WAKE_UP:
            assert (numbers, sight.end) == ([1, 2], 'COMPLETED'), sight
            assert isinstance(sight.recorded, WakeUpGoesOn) and bodies[1].started_at < sight.recorded.ended_at, sight
    assert sight.child is case.child, sight
    if case.body is BodyKind.DATABASE_STEP:
        assert sight.statements == (2,), 'the statement of a body that was stopped took effect, or the one of its retry did not'


@pytest.mark.e2e
@pytest.mark.parametrize('crew', list(Crew), ids=lambda crew: crew.value.lower())
def test_a_child_never_runs_more_bodies_at_once_than_it_has_seats(shown: Mapping[Crew, CrewShown], crew: Crew) -> None:
    beside = list(map(str, shown[crew].without_a_free_seat))
    assert beside == [], '\n'.join(beside)


@pytest.mark.e2e
def test_two_bodies_run_at_once_in_a_child_with_two_seats(shown: Mapping[Crew, CrewShown]) -> None:
    """The child of two seats is a proof only when both seats are in use."""
    crew = shown[Crew.TWO_SEATS]
    assert started_without_a_free_seat(crew.bodies, dict.fromkeys(crew.seats_of_each_process(), 1)) != []


@pytest.mark.e2e
@pytest.mark.parametrize('crew', list(Crew), ids=lambda crew: crew.value.lower())
def test_a_worker_has_a_child_for_each_seat_after_its_cases_and_leaves_none_behind(
    shown: Mapping[Crew, CrewShown], crew: Crew
) -> None:
    assert list(shown[crew].problems) == []
