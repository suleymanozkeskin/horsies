# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The shrinker (design 5): the smallest case that still fails with the same signature.

`shrink_with(case, target, reproduce, limit, moves)` first runs the case itself. If the target does not show, the result
is `NotReproducible` (a determinism finding) and nothing else runs. Otherwise it goes in rounds. A round walks the
candidates that `moves` gives, in their order, and runs each; the first candidate that shows the target becomes the case,
and a new round starts. A round in which no candidate shows the target ends the shrink: the case is then 1-minimal for
these moves. The search knows nothing of a case but its moves: `shrink(case, target, reproduce, limit)` is the search with
the moves of a generated case (`GENERATED_MOVES`, from `moves.candidates` in the order of the design).

Bound (mechanism): `case_size` is a whole number, every candidate has a smaller size than its case, so a shrink has at most
`size` accepted candidates. A round tries each candidate once; a case is run once only (a repeated case is not run again).
So the runs of a shrink are at most `(size + 1) * candidates`, `candidates` being the candidate count of the first case (the
moves lower elements and values, so no later round has more). `ByCaseSize` uses this number. Every `Moves` keeps this rule:
each candidate has a smaller size than its case. A caller may say `AtMost(n)` (its
own budget) or `NoRunsLimit()`. When the limit is hit the result says so and holds the smallest case found.

Command: `python -m tests.e2e.generated.shrink (--seed N | --case FILE) [--invariant NAME [--difference PATH] | --number N] [--attempts N] [--runs-limit N]
[--save NAME --reason TEXT --status open|fixed]`. Needs `PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`.
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import pathlib
import sys
from collections.abc import Awaitable, Callable, Hashable, Iterable
from dataclasses import dataclass
from typing import Final, Literal

from tests.e2e.generated.case import Case, canonical_json, parse_case
from tests.e2e.generated.checks import CHECKED_INVARIANTS
from tests.e2e.generated.corpus import CorpusEntry, CorpusStatus, known_open_signatures, load_corpus, save_entry
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.moves import candidates, case_size
from tests.e2e.generated.runner import signatures_after_running
from tests.e2e.generated.signature import Signature

Reproducer = Callable[[Case], Awaitable[tuple[Signature, ...]]]
"""Runs a case and gives the signatures it shows; empty when it shows none (a pass, or a case that was not observed)."""


@dataclass(frozen=True, slots=True)
class Moves[C]:
    """The search space of a shrink. `candidates` gives the smaller cases of a case, in the order to try them; `size` is
    the whole number that each candidate lowers (the bound of the module docstring)."""

    candidates: Callable[[C], Iterable[C]]
    size: Callable[[C], int]


GENERATED_MOVES: Final[Moves[Case]] = Moves(candidates=candidates, size=case_size)
"""The moves of a generated case (design 5)."""


@dataclass(frozen=True, slots=True)
class AtMost:
    """The caller's own budget: at most `runs` runs of cases, at least 1 (the first run of the case is a run). The
    command refuses a smaller number where it reads it."""

    runs: int

    def __post_init__(self) -> None:
        assert self.runs >= 1, f'AtMost needs at least 1 run, got {self.runs}'


@dataclass(frozen=True, slots=True)
class ByCaseSize:
    """`(size + 1) * candidates` of the first case: the number that the mechanism bounds (module docstring)."""


@dataclass(frozen=True, slots=True)
class NoRunsLimit:
    """The caller declares no limit."""


RunsLimit = AtMost | ByCaseSize | NoRunsLimit
StopReason = Literal['fixed_point', 'runs_limit']


@dataclass(frozen=True, slots=True)
class Shrunk[C = Case]:
    """`runs` counts every run of a case, the first one included. `stop`: `fixed_point` when no candidate shows the target;
    `runs_limit` when the limit ended the shrink (the case is the smallest found, not necessarily minimal)."""

    case: C
    size_before: int
    size_after: int
    runs: int
    rounds: int
    stop: StopReason


@dataclass(frozen=True, slots=True)
class NotReproducible[T = Signature]:
    """The first run of the case did not show the target. `seen`: what it showed."""

    seen: tuple[T, ...]


type ShrinkResult[C = Case, T = Signature] = Shrunk[C] | NotReproducible[T]


def runs_allowed[C](limit: RunsLimit, case: C, moves: Moves[C]) -> int | None:
    """The number of runs that `limit` allows for `case`; `None` for no limit."""
    match limit:
        case AtMost(runs=runs):
            return runs
        case ByCaseSize():
            return (moves.size(case) + 1) * max(1, sum(1 for _ in moves.candidates(case)))
        case NoRunsLimit():
            return None


async def shrink_with[C: Hashable, T: Hashable](
    case: C, target: T, reproduce: Callable[[C], Awaitable[tuple[T, ...]]], limit: RunsLimit, moves: Moves[C],
) -> ShrinkResult[C, T]:
    """The smallest case found that shows `target` (module docstring). Runs happen one after the other."""
    allowed = runs_allowed(limit, case, moves)
    first = await reproduce(case)
    if target not in first:
        return NotReproducible(first)
    runs, rounds = 1, 0
    current = case
    tried: set[C] = {case}
    while True:
        rounds += 1
        accepted: C | None = None
        for candidate in moves.candidates(current):
            assert moves.size(candidate) < moves.size(current), (
                f'a move gave a candidate of size {moves.size(candidate)} for a case of size {moves.size(current)}: '
                'every candidate must be smaller than its case (module docstring)'
            )
            if candidate in tried:
                continue
            if allowed is not None and runs >= allowed:
                return Shrunk(current, moves.size(case), moves.size(current), runs, rounds, 'runs_limit')
            tried.add(candidate)
            runs += 1
            if target in await reproduce(candidate):
                accepted = candidate
                break
        if accepted is None:
            return Shrunk(current, moves.size(case), moves.size(current), runs, rounds, 'fixed_point')
        current = accepted


async def shrink(case: Case, target: Signature, reproduce: Reproducer, limit: RunsLimit) -> ShrinkResult:
    """The shrink of a generated case: `shrink_with` and the moves of design 5."""
    return await shrink_with(case, target, reproduce, limit, GENERATED_MOVES)


def summary(case: Case, result: ShrinkResult, target: Signature) -> str:
    """The report of a shrink: target, sizes, runs, the listing and the case text."""
    match result:
        case NotReproducible(seen=seen):
            shown = ', '.join(s.text() for s in seen) or 'nothing'
            return f'NOT REPRODUCIBLE: target {target.text()}; the first run showed {shown}'
        case Shrunk(case=small, size_before=before, size_after=after, runs=runs, rounds=rounds, stop=stop):
            return '\n'.join(
                [
                    f'target: {target.text()}',
                    f'size {before} -> {after}; {runs} runs in {rounds} rounds; stopped at {stop}',
                    listing(small),
                    f'case text: {canonical_json(small)}',
                ]
            )


def repeating(reproduce: Reproducer, attempts: int) -> Reproducer:
    """A reproducer that runs a case up to `attempts` times and gives the signatures of every run. For a finding that shows
    in some runs of one case only (a race of the engine); `attempts` is the caller's choice."""

    async def run_again(case: Case) -> tuple[Signature, ...]:
        found: dict[Signature, None] = {}
        for _ in range(attempts):
            found.update(dict.fromkeys(await reproduce(case)))
        return tuple(found)

    return run_again


def pick_target(
    seen: tuple[Signature, ...],
    corpus: tuple[CorpusEntry, ...],
    invariant: str | None,
    number: int | None,
    difference: str | None = None,
) -> Signature | None:
    """The target of a shrink: with `number`, the signature at that 1-based position of the list that the command prints; with
    `invariant`, the first signature of that invariant; without both, the first signature that no open corpus entry knows,
    else the first signature. `None` when there is none to pick."""
    if number is not None:
        return seen[number - 1] if 1 <= number <= len(seen) else None
    if invariant is not None:
        return next((s for s in seen if s.invariant == invariant and (difference is None or s.difference == difference)), None)
    known = known_open_signatures(corpus)
    return next((s for s in seen if s not in known), seen[0] if seen else None)


async def command(args: argparse.Namespace) -> int:
    case = generate(args.seed) if args.seed is not None else parse_case(pathlib.Path(args.case).read_text(encoding='utf-8'))
    corpus = load_corpus()
    seen = await repeating(signatures_after_running, args.attempts)(case)
    print('signatures of the case: ' + '; '.join(f'{n}. {s.text()}' for n, s in enumerate(seen, start=1)))
    target = pick_target(seen, corpus, args.invariant, args.number, args.difference)
    if target is None:
        print(f'seed {case.seed}: no finding to shrink (the case shows: {[s.text() for s in seen]})')
        return 1
    limit: RunsLimit = ByCaseSize() if args.runs_limit is None else AtMost(args.runs_limit)
    reproduce = repeating(signatures_after_running, args.attempts)
    result = await shrink(case, target, reproduce, limit)
    print(summary(case, result, target))
    if args.save is not None and isinstance(result, Shrunk):
        final = await repeating(signatures_after_running, args.attempts)(result.case)
        entry = CorpusEntry(
            name=args.save,
            case=result.case,
            target=target,
            known=final,
            reason=args.reason,
            saved_on=datetime.date.today(),
            status=args.status,
        )
        print(f'saved {save_entry(entry)}')
    return 0 if isinstance(result, Shrunk) else 1


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Shrink a failing generated case.')
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument('--seed', type=int)
    source.add_argument('--case', type=str, help='a file with the case text')
    parser.add_argument('--invariant', choices=CHECKED_INVARIANTS, default=None)
    parser.add_argument('--difference', type=str, default=None, help='with --invariant: the difference path of the target')
    parser.add_argument('--attempts', type=int, default=1, help='runs of each case; the signatures of all runs count')
    parser.add_argument('--number', type=int, default=None, help='the target is this signature (1-based) of the printed list')
    parser.add_argument('--runs-limit', type=int, default=None, help='at most this many runs; default: by case size')
    parser.add_argument('--save', type=str, default=None, help='save the shrunk case in corpus/ under this name')
    parser.add_argument('--reason', type=str, default='')
    status: tuple[CorpusStatus, ...] = ('open', 'fixed')
    parser.add_argument('--status', choices=status, default='open')
    args = parser.parse_args(argv)
    if args.save is not None and not args.reason:
        parser.error('--save needs --reason')
    if args.runs_limit is not None and args.runs_limit < 1:
        parser.error('--runs-limit is at least 1: the first run of the case is a run')
    return args


if __name__ == '__main__':
    raise SystemExit(asyncio.run(command(parse_arguments(sys.argv[1:]))))
