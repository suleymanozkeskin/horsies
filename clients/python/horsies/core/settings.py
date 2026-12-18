"""The one module of the Python client that reads or writes the process environment.

The worker supervisor starts a child process that must find the app by a locator. The locator travels in the
environment variable `HORSIES_APP_LOCATOR`; a `--app` argument of the child overrides it. An empty value means the
variable is not set.
"""

from __future__ import annotations

import os
from typing import Final

APP_LOCATOR_VARIABLE: Final[str] = 'HORSIES_APP_LOCATOR'


def app_locator_from_environment() -> str | None:
    """The app locator that the parent process published, or `None` when none is set. Reads the environment once per call."""
    value = os.environ.get(APP_LOCATOR_VARIABLE, '')
    return value if value != '' else None


def publish_app_locator(locator: str) -> None:
    """Sets the app locator for this process and for the child processes that it starts."""
    os.environ[APP_LOCATOR_VARIABLE] = locator
