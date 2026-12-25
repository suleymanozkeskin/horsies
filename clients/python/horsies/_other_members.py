"""The option `others` of `wait_first`. It is in a module of its own: `_context` and `_context_calls` both need it when
they load, and each of them needs the other."""

from __future__ import annotations

from enum import Enum


class OtherMembers(Enum):
    """What `wait_first` does with the members that did not come first (each member, when `until` passed)."""

    LET_RUN = 'LET_RUN'
    """They go on: a step or a child that the body does not stop runs to its end."""
    STOP = 'STOP'
    """The open steps and children among them are stopped, as `stop_steps` does. The answer comes when they have ended, so
    the body never goes on beside one."""
