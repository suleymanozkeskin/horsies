"""The environment settings module."""

from __future__ import annotations

import pytest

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
