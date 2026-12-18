"""The command line of a worker child process and of the Linux preload parent: `[--app LOCATOR] FD WORKER_PID`."""

from __future__ import annotations

from dataclasses import dataclass
from typing import final

from horsies.core.settings import app_locator_from_environment

_CHILD_MARKER_ARGUMENT = '--horsies-child'
_APP_ARGUMENT = '--app'


@final
@dataclass(frozen=True, slots=True)
class ProcessArguments:
    """The parsed command line. `app_locator` is `None` when neither `--app` nor the environment names one."""

    app_locator: str | None
    socket_fd: int
    worker_pid: int


@final
@dataclass(frozen=True, slots=True)
class BadArguments:
    """The command line is not `[--app LOCATOR] FD WORKER_PID` with `FD >= 0` and `WORKER_PID > 0`. `cause` names what was wrong."""

    cause: str


def parse_process_arguments(argv: list[str]) -> ProcessArguments | BadArguments:
    """Parses `argv`; the `--app` value wins over the environment. Does not read or validate the locator."""
    app_locator = app_locator_from_environment()
    positional: list[str] = []
    index = 0
    while index < len(argv):
        token = argv[index]
        if token == _APP_ARGUMENT and index + 1 < len(argv):
            app_locator = argv[index + 1]
            index += 2
            continue
        if token == _CHILD_MARKER_ARGUMENT:
            index += 1
            continue
        positional.append(token)
        index += 1
    if len(positional) < 2:
        return BadArguments(f'expected a socket fd and a worker pid, got {len(positional)} positional arguments')
    try:
        socket_fd = int(positional[0])
        worker_pid = int(positional[1])
    except ValueError:
        return BadArguments(f'the socket fd and the worker pid must be integers, got {positional[0]!r} and {positional[1]!r}')
    if socket_fd < 0:
        return BadArguments(f'the socket fd must not be negative, got {socket_fd}')
    if worker_pid <= 0:
        return BadArguments(f'the worker pid must be positive, got {worker_pid}')
    return ProcessArguments(app_locator, socket_fd, worker_pid)
