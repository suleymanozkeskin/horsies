"""The environment settings module and the number of a change token."""

from __future__ import annotations

import pytest

from horsies._reasons import HorsiesDefect
from horsies._runs import ChangeToken
# SAFETY: the test pins the private `_change_token_position`; no public name reads the number of a change token
from horsies.core.durable import _change_token_position  # pyright: ignore[reportPrivateUsage]
from horsies.core.settings import APP_LOCATOR_VARIABLE, app_locator_from_environment, publish_app_locator


def test_app_locator_from_environment_is_none_when_unset_or_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unset variable and an empty one both mean no locator."""
    monkeypatch.delenv(APP_LOCATOR_VARIABLE, raising=False)
    assert app_locator_from_environment() is None
    monkeypatch.setenv(APP_LOCATOR_VARIABLE, '')
    assert app_locator_from_environment() is None


def test_publish_app_locator_is_read_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """The published locator is what the settings module reads."""
    monkeypatch.delenv(APP_LOCATOR_VARIABLE, raising=False)
    publish_app_locator('module:app')
    try:
        assert app_locator_from_environment() == 'module:app'
    finally:
        monkeypatch.delenv(APP_LOCATOR_VARIABLE, raising=False)


def test_change_token_number_reads_the_decimal_text() -> None:
    """A token that the core made carries its number as decimal text."""
    # SAFETY: the test pins the private `_change_token_position` and builds the token with the private `_from_raw`, which keeps the raw text
    assert _change_token_position(ChangeToken._from_raw('42').to_text()) == 42  # pyright: ignore[reportPrivateUsage]


def test_change_token_without_a_number_is_a_defect() -> None:
    """A token text that is no number is not turned into 0: it raises a `HorsiesDefect` naming the text."""
    with pytest.raises(HorsiesDefect, match="'not-a-number'"):
        # SAFETY: the test pins the private `_change_token_position` and builds the token with the private `_from_raw`, which keeps the raw text
        _change_token_position(ChangeToken._from_raw('not-a-number').to_text())  # pyright: ignore[reportPrivateUsage]
