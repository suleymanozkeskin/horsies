"""The app locator of this process, and the one module of the Python client that reads or writes the process environment.

A child process of a worker finds the app by a locator, which the worker gives it on its command line (`--app`).
`perennial worker <app>` keeps the locator in its process, not in the environment: a program that the code of the app
starts inherits the environment, and with the locator in it the children of that program would serve this app and not
their own. A user can set a locator by hand in the variable `PERENNIAL_APP_LOCATOR`; an empty value means that it is not set.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Generator
from typing import Final

APP_LOCATOR_VARIABLE: Final[str] = 'PERENNIAL_APP_LOCATOR'

_locator_of_the_command: str | None = None
"""The locator that `perennial worker` was given; `None` when the command does not run in this process."""


@contextlib.contextmanager
def app_locator_of_the_worker_command(locator: str) -> Generator[None, None, None]:
    """Keeps the locator that `perennial worker` was given while the command runs. Does not change the environment."""
    global _locator_of_the_command
    _locator_of_the_command = locator
    try:
        yield
    finally:
        _locator_of_the_command = None


def app_locator_of_this_process() -> str | None:
    """The locator of the running `perennial worker` command, else the one in the environment; `None` when there is none."""
    if _locator_of_the_command is not None:
        return _locator_of_the_command
    return app_locator_from_environment()


def app_locator_from_environment() -> str | None:
    """The value of `PERENNIAL_APP_LOCATOR`, or `None` when it is not set or empty. Reads the environment once per call."""
    value = os.environ.get(APP_LOCATOR_VARIABLE, '')
    return value if value != '' else None


def python_path_of_the_environment() -> list[str]:
    """The entries of `PYTHONPATH`, in their order; one empty entry when it is not set. Python reads an empty entry as the
    current folder. Reads the environment once per call."""
    return os.environ.get('PYTHONPATH', '').split(os.pathsep)


def forget_app_locator() -> None:
    """Removes a locator that a user set by hand from the environment of this process. A child of a worker calls this
    after it read its own locator, for the programs that its task bodies start."""
    os.environ.pop(APP_LOCATOR_VARIABLE, None)
