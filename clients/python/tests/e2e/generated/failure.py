"""The failure report of a generated run: the report, the seed, the shrunk case and the corpus entry to add.

A runner calls this when a case fails with a finding that no open corpus entry knows. The shrinker runs within the
named report bound of `bounds.REPORT_SHRINK_RUNS_MAXIMUM`; the entry is printed, never written, so a reviewer triages
the finding and adds the entry under its own name and reason.
"""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from tests.e2e.generated.bounds import REPORT_SHRINK_RUNS_MAXIMUM
from tests.e2e.generated.case import Case
from tests.e2e.generated.checks import CheckReport, format_report
from tests.e2e.generated.corpus import CorpusEntry, entry_text
from tests.e2e.generated.listing import listing
from tests.e2e.generated.shrink import AtMost, NotReproducible, ShrinkResult, Shrunk, pick_target, shrink, summary
from tests.e2e.generated.signature import Signature

Reproducer = Callable[[Case], Awaitable[tuple[Signature, ...]]]
SyncReproducer = Callable[[Case], tuple[Signature, ...]]


@dataclass(frozen=True, slots=True)
class FailureDraft:
    """The printed failure report of one unknown finding: the text, the target and the entry to add."""

    text: str
    target: Signature
    entry: CorpusEntry


def target_of(signatures: tuple[Signature, ...], corpus: tuple[CorpusEntry, ...]) -> Signature | None:
    """The signature a shrink keeps: the first one that no open corpus entry knows, else the first signature."""
    return pick_target(signatures, corpus, None, None)


def draft_entry(case: Case, target: Signature, known: tuple[Signature, ...], saved_on: datetime.date) -> CorpusEntry:
    """The corpus entry to add for a shrunk case: an open entry whose target is the kept finding."""
    seed = int(case.seed, 16)
    return CorpusEntry(
        name=f'{target.invariant}_seed_{seed}',
        case=case,
        target=target,
        known=tuple(dict.fromkeys(known)),
        reason=f'found by seed {seed}: {target.text()}',
        saved_on=saved_on,
        status='open',
    )


def format_failure(
    case: Case,
    report: CheckReport,
    result: ShrinkResult | None,
    target: Signature | None,
    entry: CorpusEntry | None,
) -> str:
    """The complete failure report: the checker report, the seed, the shrunk case and the corpus entry text."""
    lines = [format_report(report), f'seed {int(case.seed, 16)} ({case.seed})']
    match result:
        case None:
            lines.append('shrunk case: none')
            lines.append(listing(case))
        case NotReproducible():
            lines.append('shrunk case: not reproducible')
            lines.append(summary(case, result, target) if target is not None else 'no target signature')
            lines.append(listing(case))
        case Shrunk():
            assert target is not None, 'a shrink result needs its target signature'
            lines.append('shrunk case:')
            lines.append(summary(case, result, target))
    if entry is not None:
        lines.append(f'corpus entry to add: {entry.name}.json')
        lines.append(entry_text(entry).rstrip('\n'))
    return '\n'.join(lines)


async def report_failure(
    case: Case,
    report: CheckReport,
    target: Signature,
    reproduce: Reproducer,
    saved_on: datetime.date | None = None,
) -> FailureDraft:
    """Shrinks an unknown failure inside the report bound and gives the report text and the entry to add."""
    today = saved_on if saved_on is not None else datetime.datetime.now(datetime.timezone.utc).date()
    result = await shrink(case, target, reproduce, AtMost(REPORT_SHRINK_RUNS_MAXIMUM))
    match result:
        case Shrunk(case=small):
            known = await reproduce(small)
            entry = draft_entry(small, target, known, today)
            return FailureDraft(format_failure(case, report, result, target, entry), target, entry)
        case NotReproducible():
            return FailureDraft(format_failure(case, report, result, target, None), target, draft_entry(case, target, (), today))


def report_failure_sync(
    case: Case,
    report: CheckReport,
    target: Signature,
    reproduce: SyncReproducer,
    saved_on: datetime.date | None = None,
) -> FailureDraft:
    """The synchronous form of `report_failure` for a runner whose reproducer is synchronous."""

    async def as_async(candidate: Case) -> tuple[Signature, ...]:
        return reproduce(candidate)

    return asyncio.run(report_failure(case, report, target, as_async, saved_on))
