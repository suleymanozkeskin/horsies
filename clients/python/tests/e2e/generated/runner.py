# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Runs a case and says what the checker found, in the words of the corpus (design 3.3, 4, 5).

`judge_case` runs one case in a database of its own (`case_runner.run_case`) and judges the observation (`checks.judge`).
`classify` says whether the findings of a failing case are all known to the open corpus entries: such a case is a known
finding of this build, not a new one. Nothing here raises for a failing case; a failing case is data.
"""

from __future__ import annotations

from dataclasses import dataclass

from tests.e2e.generated.case import Case
from tests.e2e.generated.case_runner import CaseNotObserved, CaseObserved, run_case
from tests.e2e.generated.checks import CheckReport, judge
from tests.e2e.generated.corpus import CorpusEntry, known_open_signatures
from tests.e2e.generated.signature import Signature, signatures_of


@dataclass(frozen=True, slots=True)
class Passed:
    """Every invariant held."""

    report: CheckReport
    seconds: float


@dataclass(frozen=True, slots=True)
class Failed:
    """At least one invariant broke. `signatures`: the distinct signatures of the findings, in report order."""

    report: CheckReport
    signatures: tuple[Signature, ...]
    seconds: float


@dataclass(frozen=True, slots=True)
class NotObserved:
    """The case left the time grid or the engine refused a step: no observation exists, so nothing is judged. `text` names the
    cause."""

    seed: str
    text: str


Judged = Passed | Failed | NotObserved


async def judge_case(case: Case) -> Judged:
    """Runs `case` once and judges it."""
    ran = await run_case(case)
    match ran:
        case CaseNotObserved(failure=failure, seed=seed):
            return NotObserved(seed, repr(failure))
        case CaseObserved(observation=observation, times=times):
            report = judge(case, observation)
            if report.passed:
                return Passed(report, times.total)
            return Failed(report, signatures_of(report), times.total)


async def signatures_after_running(case: Case) -> tuple[Signature, ...]:
    """The signatures that a run of `case` shows; empty when it passes and when it was not observed. This is the reproducer
    of the shrinker: a case that was not observed does not reproduce a finding."""
    judged = await judge_case(case)
    match judged:
        case Failed(signatures=signatures):
            return signatures
        case Passed() | NotObserved():
            return ()


@dataclass(frozen=True, slots=True)
class KnownFindings:
    """Every signature of the case is a known finding of an open corpus entry; `names` are those entries."""

    names: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NewFindings:
    """`signatures`: those that no open corpus entry knows."""

    signatures: tuple[Signature, ...]


def classify(signatures: tuple[Signature, ...], corpus: tuple[CorpusEntry, ...]) -> KnownFindings | NewFindings:
    """Splits the signatures of a failing case by the open entries of the corpus."""
    known = known_open_signatures(corpus)
    new = tuple(s for s in signatures if s not in known)
    if new:
        return NewFindings(new)
    names = tuple(e.name for e in corpus if e.status == 'open' and any(s in e.known for s in signatures))
    return KnownFindings(names)
