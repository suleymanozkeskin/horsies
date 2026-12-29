# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The shrinker (design 5): the smallest case that still fails with the same signature.

`shrink(case, target, reproduce, limit)` first runs the case itself. If the target signature does not show, the result is
`NotReproducible` (a determinism finding) and nothing else runs. Otherwise it goes in rounds. A round walks the candidates of
`moves.candidates` in the order of the design and runs each; the first candidate that shows the target becomes the case, and
a new round starts. A round in which no candidate shows the target ends the shrink: the case is then 1-minimal for these moves.

Bound (mechanism): `case_size` is a whole number, every candidate has a smaller size than its case, so a shrink has at most
`size` accepted candidates. A round tries each candidate once; a case text is run once only (a repeated text is not run again).
So the runs of a shrink are at most `(size + 1) * candidates`, `candidates` being the candidate count of the first case (the
edits lower elements and values, so no later round has more). `ByCaseSize` uses this number. A caller may say `AtMost(n)` (its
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
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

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
class AtMost:
    """The caller's own budget: at most `runs` runs of cases."""

    runs: int


@dataclass(frozen=True, slots=True)
class ByCaseSize:
    """`(size + 1) * candidates` of the first case: the number that the mechanism bounds (module docstring)."""


@dataclass(frozen=True, slots=True)
class NoRunsLimit:
    """The caller declares no limit."""


RunsLimit = AtMost | ByCaseSize | NoRunsLimit
StopReason = Literal['fixed_point', 'runs_limit']


@dataclass(frozen=True, slots=True)
class Shrunk:
    """`runs` counts every run of a case, the first one included. `stop`: `fixed_point` when no candidate shows the target;
    `runs_limit` when the limit ended the shrink (the case is the smallest found, not necessarily minimal)."""

    case: Case
    size_before: int
    size_after: int
    runs: int
    rounds: int
    stop: StopReason


@dataclass(frozen=True, slots=True)
class NotReproducible:
    """The first run of the case did not show the target. `seen`: what it showed."""

    seen: tuple[Signature, ...]


ShrinkResult = Shrunk | NotReproducible


def runs_allowed(limit: RunsLimit, case: Case) -> int | None:
    """The number of runs that `limit` allows for `case`; `None` for no limit."""
    match limit:
        case AtMost(runs=runs):
            return runs
        case ByCaseSize():
            return (case_size(case) + 1) * max(1, sum(1 for _ in candidates(case)))
        case NoRunsLimit():
            return None


async def shrink(case: Case, target: Signature, reproduce: Reproducer, limit: RunsLimit) -> ShrinkResult:
    """The smallest case found that shows `target` (module docstring). Runs happen one after the other."""
    allowed = runs_allowed(limit, case)
    first = await reproduce(case)
    if target not in first:
        return NotReproducible(first)
    runs, rounds = 1, 0
    current = case
    tried: set[Case] = {case}
    while True:
        rounds += 1
        accepted: Case | None = None
        for candidate in candidates(current):
            if candidate in tried:
                continue
            if allowed is not None and runs >= allowed:
                return Shrunk(current, case_size(case), case_size(current), runs, rounds, 'runs_limit')
            tried.add(candidate)
            runs += 1
            if target in await reproduce(candidate):
                accepted = candidate
                break
        if accepted is None:
            return Shrunk(current, case_size(case), case_size(current), runs, rounds, 'fixed_point')
        current = accepted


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
    return args


if __name__ == '__main__':
    raise SystemExit(asyncio.run(command(parse_arguments(sys.argv[1:]))))
