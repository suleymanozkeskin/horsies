"""The environment settings module."""

from __future__ import annotations

import pytest

from perennial.core.settings import (
    APP_LOCATOR_VARIABLE,
    app_locator_from_environment,
    app_locator_of_the_worker_command,
    app_locator_of_this_process,
)


def test_app_locator_from_environment_is_none_when_unset_or_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unset variable and an empty one both mean no locator."""
    monkeypatch.delenv(APP_LOCATOR_VARIABLE, raising=False)
    assert app_locator_from_environment() is None
    monkeypatch.setenv(APP_LOCATOR_VARIABLE, '')
    assert app_locator_from_environment() is None


def test_the_locator_of_the_worker_command_wins_over_the_variable_while_the_command_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The command keeps its locator in the process and leaves the environment as it is; after it the variable counts."""
    monkeypatch.setenv(APP_LOCATOR_VARIABLE, 'by_hand:app')
    with app_locator_of_the_worker_command('module:app'):
        assert app_locator_of_this_process() == 'module:app'
        assert app_locator_from_environment() == 'by_hand:app'
    assert app_locator_of_this_process() == 'by_hand:app'
    monkeypatch.delenv(APP_LOCATOR_VARIABLE)
    assert app_locator_of_this_process() is None
