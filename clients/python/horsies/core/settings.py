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


def forget_app_locator() -> None:
    """Removes the app locator from the environment of this process, when it is there. A child of the worker calls this
    after it read its locator: a program that a task body starts inherits the environment of the child, and with the
    locator in it the children of that program would serve this app and not their own."""
    os.environ.pop(APP_LOCATOR_VARIABLE, None)
