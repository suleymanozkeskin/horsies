"""The shared base of the generated wire records (`_catalog/wire_common.py`): a record keeps what a frozen dataclass with slots
and keyword members gives, with no generated method of its own."""

from __future__ import annotations

import copy
import pickle
from types import ModuleType
from typing import Any, get_type_hints

import pytest

import perennial
from perennial._catalog import wire_context, wire_ops
from perennial._catalog.wire_common import WireRecord


class Page(WireRecord):
    size: int
    after: str | None = None


class First(WireRecord):
    pass


class Last(WireRecord):
    pass


def test_a_record_has_its_members_as_slots_and_takes_a_written_default() -> None:
    page = Page(size=5)
    assert (page.size, page.after) == (5, None)
    assert not hasattr(page, '__dict__')
    assert get_type_hints(Page) == {'size': int, 'after': str | None}
    assert repr(page) == 'Page(size=5, after=None)'


def test_records_are_equal_by_their_class_and_their_members() -> None:
    assert Page(size=5) == Page(size=5, after=None)
    assert hash(Page(size=5)) == hash(Page(size=5))
    assert Page(size=5) != Page(size=6)
    assert First() != Last()


def test_a_copy_of_a_record_is_equal_to_it() -> None:
    page = Page(size=5, after='next')
    assert [copy.copy(page), copy.deepcopy(page), pickle.loads(pickle.dumps(page))] == [page] * 3


def test_a_record_that_is_made_without_a_member_is_a_defect() -> None:
    page: Any = Page
    with pytest.raises(perennial.PerennialDefect, match=r"without its member 'size'"):
        page(after='next')


def test_a_write_to_a_record_is_a_defect() -> None:
    page: Any = Page(size=5)
    with pytest.raises(perennial.PerennialDefect, match=r"its member 'size' was written"):
        page.size = 6
    with pytest.raises(perennial.PerennialDefect, match=r"its member 'size' was deleted"):
        del page.size
    assert page.size == 5


@pytest.mark.parametrize('catalog', [wire_ops, wire_context])
def test_every_record_class_of_a_catalog_shares_the_methods_of_the_base(catalog: ModuleType) -> None:
    """A class with methods of its own takes several times the memory, in every process."""
    records = [value for value in vars(catalog).values() if isinstance(value, type) and issubclass(value, WireRecord) and value is not WireRecord]
    assert records
    own = {name for record in records for name, value in vars(record).items() if callable(value)}
    assert own == set()
