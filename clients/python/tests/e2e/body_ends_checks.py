"""The checks that every case makes, over the bodies that its worker ran. All of them are pure.

Two checks look for the fault: a body that starts beside one that still runs, in its run or on its seat, and a line that a
body writes after the recorded end of its work. The others look whether the case could show the fault at all: the body did
what its case says, and another run wanted the seat."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final, assert_never

from tests.e2e.body_ends_cases import ChildAfter, Does
from tests.e2e.body_ends_lines import Body, Mark

WENT_ON_FOR: Final[float] = 2.5
"""Seconds. At least so long a body goes on after its stop, and the work of a body after its return. It is longer than the
shortest delay of a retry (1 s), so a retry that waits for nothing starts in this time."""
ENDS_SOON: Final[float] = 1.0
"""Seconds from what ends a body to its end."""
SEAT_IS_TAKEN_WITHIN: Final[float] = 2.0
"""Seconds from the end of a body to the next run on its seat, while other runs wait for that seat. It is shorter than
`WENT_ON_FOR`: a seat that is free at the stop or at the return of its body gets a run while the lines go on."""


# --- the fault


@dataclass(frozen=True)
class StartedBeside:
    """The body `later` started while the bodies `earlier` still ran."""

    later: Body
    earlier: tuple[Body, ...]

    def is_fault_of(self, run: str) -> bool:
        """Whether a body of `run` lost its seat, or its run, while it still ran. The later body did nothing wrong."""
        return any(body.run == run for body in self.earlier)

    def __str__(self) -> str:
        return f'{self.later} started beside {" and ".join(map(self._still_running, self.earlier))}'

    def _still_running(self, body: Body) -> str:
        went_on = body.last_line_at - self.later.started_at
        if went_on > 0:
            return f'{body}, which wrote lines for {went_on:.2f} s after that'
        return f'{body}, which wrote no end, and whose process still lived'


def started_beside_its_own_run(bodies: Sequence[Body]) -> list[StartedBeside]:
    """Each body that started while an earlier body of its run still ran.

    A body runs up to its last line. One that wrote no end runs as long as its process lives: it can be held where it writes
    no line. The later body looked for that process at its own start."""

    def still_ran(earlier: Body, later: Body) -> bool:
        lives_on = not earlier.wrote_its_end and earlier.pid in later.beside
        return earlier.last_line_at > later.started_at or lives_on

    return [one for own in _by(bodies, lambda body: body.run).values() for one in _started_beside(own, 1, still_ran)]


def started_without_a_free_seat(bodies: Sequence[Body], seats: Mapping[int, int]) -> list[StartedBeside]:
    """Each body that started in a process in which every seat still held a body. `seats` has the seats of each process."""

    def still_ran(earlier: Body, later: Body) -> bool:
        return earlier.last_line_at > later.started_at or not earlier.wrote_its_end

    in_each_process = _by(bodies, lambda body: body.pid)
    return [one for pid, own in in_each_process.items() for one in _started_beside(own, seats[pid], still_ran)]


def _by[Key](bodies: Sequence[Body], key: Callable[[Body], Key]) -> dict[Key, list[Body]]:
    grouped: dict[Key, list[Body]] = {}
    for body in bodies:
        grouped.setdefault(key(body), []).append(body)
    return grouped


def _started_beside(
    bodies: Sequence[Body], places: int, still_ran: Callable[[Body, Body], bool]
) -> list[StartedBeside]:
    """Each of `bodies` that started while `places` or more of the earlier ones still ran."""
    in_order = sorted(bodies, key=lambda body: body.started_at)
    found = [
        StartedBeside(later=later, earlier=tuple(earlier for earlier in in_order[:index] if still_ran(earlier, later)))
        for index, later in enumerate(in_order)
    ]
    return [one for one in found if len(one.earlier) >= places]


def written_after_the_end(body: Body, ended_at: float) -> str:
    """An empty text, or what `body` wrote after `ended_at`, the recorded end of its work. This check needs no other run: it
    sees an end that is written too early also when nothing else comes."""
    after = [line.at for line in body.lines if line.at > ended_at]
    return '' if not after else f'{body} wrote {len(after)} lines after its recorded end, up to {after[-1] - ended_at:.2f} s after it'


# --- whether the case could show the fault


def not_done_by(body: Body, does: Does) -> str:
    """An empty text when the lines of `body` show what `does` says, else what they do not show."""
    cancels = body.times_of(Mark.CANCEL)
    stops = body.times_of(Mark.REQUEST, Mark.CANCEL, Mark.REFUSED)
    returns = body.times_of(Mark.RETURNS)
    match does:
        case Does.RETURNS | Does.RAISES:
            return '' if body.wrote_its_end and not stops else 'it did not end by itself'
        case Does.ENDS_ITS_PROCESS | Does.BLOCKS_ITS_LOOP | Does.NEVER_ENDS:
            return 'it wrote its end' if body.wrote_its_end else ''
        case Does.STOPS_AT_THE_REQUEST:
            return 'it was cancelled' if cancels else _not_ended_soon_after(body.times_of(Mark.REQUEST), body, 'its stop request')
        case Does.ENDS_AT_THE_CANCEL:
            return _not_ended_soon_after(cancels, body, 'its cancel')
        case Does.GOES_ON_FOR_A_TIME:
            # A body with no end went on up to the end of its process. The cancel is the last thing that reaches a body.
            return _not_gone_on_after(cancels or stops, body, 'its stop') if body.wrote_its_end else ''
        case Does.LEAVES_WORK:
            return _not_gone_on_after(returns, body, 'its return')
        case Does.LEAVES_WORK_THAT_NEVER_ENDS:
            return 'it did not return' if not returns else 'its work ended' if body.wrote_its_end else ''
        case Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL:
            return _not_ended_soon_after(cancels, body, 'the cancel of its work') if returns else 'it did not return'
        case _:
            assert_never(does)


def _not_ended_soon_after(times: Sequence[float], body: Body, what: str) -> str:
    if not times or not body.wrote_its_end:
        return f'it did not reach {what} and its end'
    needed = body.last_line_at - times[0]
    return '' if needed < ENDS_SOON else f'it ended only {needed:.2f} s after {what}'


def _not_gone_on_after(times: Sequence[float], body: Body, what: str) -> str:
    if not times or not body.wrote_its_end:
        return f'it did not reach {what} and its end'
    went_on = body.last_line_at - times[0]
    return '' if went_on >= WENT_ON_FOR else f'it wrote lines for only {went_on:.2f} s after {what}'


def nobody_wanted_the_seat(
    first: Body, *, followers: Sequence[Body], sent_at: Mapping[str, float], child: ChildAfter
) -> str:
    """An empty text when other runs wanted the seat of `first` while it ran: one was sent before the last line of `first` and
    started after it. In a child that stays, the next run also came soon: so it would have come early too."""
    waited = [one for one in followers if sent_at[one.run] < first.last_line_at <= one.started_at]
    if not waited:
        return f'no run waited for the seat of {first}'
    if child is ChildAfter.REPLACED:
        return ''
    later = [one.started_at - first.last_line_at for one in followers if one.pid == first.pid and one.started_at >= first.last_line_at]
    if not later:
        return f'no run came to the seat of {first} after it'
    return '' if min(later) < SEAT_IS_TAKEN_WITHIN else f'the next run came to the seat of {first} only {min(later):.2f} s after it'


def no_seat_was_free(first: Body, *, followers: Sequence[Body]) -> str:
    """An empty text when another process had a free seat while `first`, or its work, went on: a run came to it. A second body
    that starts too early needs such a seat. When `first` did not go on for long, no second body could start in that time."""
    went_on_from = min(first.times_of(Mark.REQUEST, Mark.CANCEL, Mark.REFUSED, Mark.RETURNS), default=first.last_line_at)
    if first.last_line_at - went_on_from < WENT_ON_FOR:
        return ''
    came = [one for one in followers if went_on_from < one.started_at < first.last_line_at and one.pid != first.pid]
    return '' if came else f'no other seat was free while {first} went on'
