"""The option `unfinished` of `wait`, `wait_first` and `wait_first_list`. It is in a module of its own: `_context` and `_context_calls` both need it when
they load, and each of them needs the other."""

from __future__ import annotations

from enum import Enum


class Unfinished(Enum):
    """What `wait`, `wait_first` and `wait_first_list` do with the members that have not finished when the answer comes."""

    LET_RUN = 'LET_RUN'
    """They go on: a step or a child that the body does not stop runs to its end."""
    STOP = 'STOP'
    """The open steps and children among them are stopped, as `stop_steps` does. The answer comes when they have ended, so
    the body never goes on beside one."""
