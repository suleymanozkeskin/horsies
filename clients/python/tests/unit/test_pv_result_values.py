"""`Ok` and `Err`: equality by type and value, hash, text form, and a closed set of attributes."""

from __future__ import annotations

import pytest

import perennial


def test_an_ok_and_an_err_that_hold_the_same_value_are_not_equal() -> None:
    assert perennial.Ok(1) != perennial.Err(1)
    assert not (perennial.Ok(1) == perennial.Err(1))
    assert perennial.Err(1) != perennial.Ok(1)


@pytest.mark.parametrize('other', ['abc', 1, None, (1,), [1]])
def test_an_ok_and_an_err_are_not_equal_to_a_value_that_is_not_a_result(other: object) -> None:  # SAFETY: the parametrized cases give values of different types
    assert perennial.Ok(1) != other
    assert perennial.Err(1) != other


def test_the_inner_values_of_two_results_are_compared_by_value_and_by_type() -> None:
    assert perennial.Ok('0') != perennial.Ok(0)
    assert perennial.Err('0') != perennial.Err(0)
    assert perennial.Ok(1) == perennial.Ok(1)
    assert perennial.Err([1, 2]) == perennial.Err([1, 2])


def test_not_equal_is_false_for_two_equal_results() -> None:
    assert not (perennial.Ok(1) != perennial.Ok(1))
    assert not (perennial.Err('x') != perennial.Err('x'))


def test_equal_results_have_equal_hashes_and_a_set_holds_each_distinct_result_once() -> None:
    assert hash(perennial.Ok(1)) == hash(perennial.Ok(1))
    assert len({perennial.Ok(1), perennial.Err('2'), perennial.Ok(1), perennial.Err('2')}) == 2
    assert len({perennial.Ok(1), perennial.Ok(2)}) == 2


def test_an_ok_and_an_err_with_the_same_inner_value_are_two_members_of_a_set() -> None:
    assert len({perennial.Ok('a'), perennial.Err('a')}) == 2


def test_the_text_form_of_a_result_evaluates_to_an_equal_result() -> None:
    assert repr(perennial.Ok(123)) == 'Ok(123)'
    assert repr(perennial.Err(-1)) == 'Err(-1)'
    assert eval(repr(perennial.Ok(123)), {'Ok': perennial.Ok}) == perennial.Ok(123)  # noqa: S307
    assert eval(repr(perennial.Err(-1)), {'Err': perennial.Err}) == perennial.Err(-1)  # noqa: S307


@pytest.mark.parametrize('result', [perennial.Ok(1), perennial.Err(1)], ids=['ok', 'err'])
def test_a_result_refuses_an_attribute_that_it_does_not_have(result: perennial.Ok[int] | perennial.Err[int]) -> None:
    with pytest.raises(AttributeError):
        result.extra = 1  # pyright: ignore[reportAttributeAccessIssue]  # SAFETY: a result refuses a new member; the test assigns one on purpose


def _an_ok() -> perennial.Ok[int] | perennial.Err[int]:
    return perennial.Ok(1)


def test_an_ok_does_not_match_the_pattern_of_an_err_and_the_case_of_an_ok_after_it_is_reached() -> None:
    reached = ''
    match _an_ok():
        case perennial.Err(value):
            reached = f'err {value}'
        case perennial.Ok(value):
            reached = f'ok {value}'
    assert reached == 'ok 1'
