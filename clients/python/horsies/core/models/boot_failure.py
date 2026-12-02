"""Why a worker child failed to boot, as closed cause types.

A child reports the causes that it can see in its boot failure frame. The
worker parent sees a spawn failure and a ready frame that did not come in
time itself. Each cause here is either one that can clear by itself, or one
that is the same on every boot of the same code and settings.
``ClearableBootCause`` names the causes that can keep a slot down: the
first group, and a pool setup that failed or a ready frame that did not come
in time while another child of the worker serves. The worker parent adds the
causes that it alone sees (``core/src/worker/executor/supervisor/boot.rs``).

This module is pure. It does no I/O and holds no state.
"""

from __future__ import annotations

import errno
from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType
from typing import Final, TypeAlias, assert_never



class ShortageErrno(Enum):
    """An errno that names an OS resource limit.

    A boot that fails with one can succeed later, when the resource is free
    again. ``CLEARABLE_ERRNOS`` maps the errno numbers to these names.
    """

    EMFILE = 'EMFILE'
    ENFILE = 'ENFILE'
    ENOMEM = 'ENOMEM'
    EAGAIN = 'EAGAIN'


# The only errno values that make a boot failure one that can clear:
# EMFILE: this process holds its limit of open file descriptors.
# ENFILE: the system holds its limit of open files.
# ENOMEM: the kernel could not allocate memory.
# EAGAIN: a process or thread limit, or a short kernel shortage. EWOULDBLOCK
# has the same number on Linux and macOS.
# Any other errno is a cause that repeats.
CLEARABLE_ERRNOS: Final[Mapping[int, ShortageErrno]] = MappingProxyType(
    {
        errno.EMFILE: ShortageErrno.EMFILE,
        errno.ENFILE: ShortageErrno.ENFILE,
        errno.ENOMEM: ShortageErrno.ENOMEM,
        errno.EAGAIN: ShortageErrno.EAGAIN,
    },
)


def cut_text(text: str, limit: int) -> str:
    """Return ``text`` as valid UTF-8, cut to at most ``limit`` characters.

    Text from an exception can hold a lone surrogate, which JSON text cannot
    encode. Pure.
    """
    return text.encode('utf-8', 'backslashreplace').decode('utf-8')[:limit]


@dataclass(frozen=True, slots=True)
class AppLoadFailed:
    """Locating or importing the app or its task modules raised.

    The same code raises again, so this cause repeats.
    """


@dataclass(frozen=True, slots=True)
class ChildPoolSetupFailed:
    """The child could not set up its database connection pool, for example
    because the URL does not parse.

    On its own, this cause repeats: the same settings fail again. While
    another child of the worker serves, it can clear: that child set up its
    pool with the same settings. Then only the slot goes down, and the
    worker boots it again later.
    """


@dataclass(frozen=True, slots=True)
class NotReadyInTime:
    """The child sent no ready frame within the ready bound of the child.
    The worker parent sees this cause, not the child.

    On its own, this cause repeats. While another child of the worker
    serves, it can clear: that child booted the same code in time. Then
    only the slot goes down, and the worker boots it again later.
    """


@dataclass(frozen=True, slots=True)
class ResourceShortage:
    """A boot step failed with an errno in ``CLEARABLE_ERRNOS``.

    This cause can clear.
    """

    errno: ShortageErrno


@dataclass(frozen=True, slots=True)
class TaskLoopCreateFailed:
    """The app has an ``async def`` task, and the child could not create the
    event loop for it, for a cause other than an errno in
    ``CLEARABLE_ERRNOS``: for example an event loop policy that raises.

    The same code and settings fail again, so this cause repeats. An errno in
    ``CLEARABLE_ERRNOS`` is a ``ResourceShortage`` instead.
    """


@dataclass(frozen=True, slots=True)
class ThreadStartRefused:
    """The OS refused a thread that the child starts at boot: the thread
    that reads frames from the worker, the watchdog of a start hook, a thread
    of the connection pool, or a writer, watchdog or seat thread of a shared
    child.

    This cause can clear.
    """


class ThreadStartRefusedError(RuntimeError):
    """A boot step could not start a thread. ``thread`` names the thread, and
    ``refusal`` is the ``RuntimeError`` that ``Thread.start`` raised.

    A boot step raises this in place of that error, so the boot names the
    cause ``ThreadStartRefused`` and not the cause of the step.
    """

    def __init__(self, thread: str, refusal: RuntimeError) -> None:
        super().__init__(f'{thread}: {refusal}')
        self.thread = thread
        self.refusal = refusal


@dataclass(frozen=True, slots=True)
class SpawnFailed:
    """The OS refused to start the child process with an errno outside
    ``CLEARABLE_ERRNOS``, for example ``ENOENT`` or ``EACCES`` for the
    interpreter, or a forked child did not reach the worker in time. The
    worker parent sees this cause, not the child.

    The worker cannot tell that the next start differs, so this cause
    repeats. An errno in ``CLEARABLE_ERRNOS`` is a ``ResourceShortage``
    instead.
    """


def shortage_or[StepCause](
    exc: BaseException,
    step_cause: StepCause,
) -> ResourceShortage | StepCause:
    """Name the cause of an exception that a boot step raised.

    An ``OSError`` whose errno is in ``CLEARABLE_ERRNOS`` is a
    ``ResourceShortage``, which can clear. Any other exception is
    ``step_cause``, the cause of that step. Only the exception itself is
    read, not its ``__cause__``. Pure.
    """
    match exc:
        case OSError(errno=int() as number) if number in CLEARABLE_ERRNOS:
            return ResourceShortage(CLEARABLE_ERRNOS[number])
        case _:
            return step_cause


ReportedBootCause: TypeAlias = (
    AppLoadFailed
    | ChildPoolSetupFailed
    | ResourceShortage
    | TaskLoopCreateFailed
    | ThreadStartRefused
)
ClearableBootCause: TypeAlias = (
    ResourceShortage | ThreadStartRefused | ChildPoolSetupFailed | NotReadyInTime
)
ModelBootCause: TypeAlias = ReportedBootCause | SpawnFailed | NotReadyInTime


def describe_boot_cause(cause: ModelBootCause) -> str:
    """Return the cause as short text for logs and error messages."""
    match cause:
        case AppLoadFailed():
            return 'the app or a task module could not be imported'
        case ChildPoolSetupFailed():
            return 'the child could not set up its database connection pool'
        case ResourceShortage(errno=shortage_errno):
            return f'the OS ran short of a resource ({shortage_errno.value})'
        case TaskLoopCreateFailed():
            return 'the child could not create the event loop for async tasks'
        case ThreadStartRefused():
            return 'the OS refused a thread of the child'
        case SpawnFailed():
            return 'the OS refused to start the child process'
        case NotReadyInTime():
            return 'the child was not ready in time'
        case _ as unreachable:
            assert_never(unreachable)


