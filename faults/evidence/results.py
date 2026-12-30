"""Collects the results of the reports of one commit.

A report is the ``report.json`` of ``faults/run`` (it has ``entries``) or of the fault jobs of ``group-verify`` (it has ``rows``).
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, assert_never

from faults.evidence.commit_source import GitFailed, SourceDiffers, compare_source
from faults.runner.model import Err, Ok, Outcome, Verdict

SHORTEST_COMMIT: Final = 10
"""The fewest characters of a commit id that a report may give. ``faults/run`` writes 12, ``group-verify`` writes 40."""

RESULTS_VERSION: Final = 1


@dataclass(frozen=True, slots=True)
class RunFacts:
    """One run that gave results."""

    source: str
    profile: str
    date: str


@dataclass(frozen=True, slots=True)
class Results:
    """The results of one commit: for each proof id its verdict in each profile."""

    commit: str
    runs: tuple[RunFacts, ...]
    verdicts: Mapping[str, Mapping[str, Verdict]]


@dataclass(frozen=True, slots=True)
class ReportUnreadable:
    path: str
    cause: str


@dataclass(frozen=True, slots=True)
class CommitUnknown:
    """A report does not name the commit that it ran."""

    path: str
    found: str


@dataclass(frozen=True, slots=True)
class CommitsDiffer:
    """Two reports are from different commits."""

    first_path: str
    first: str
    second_path: str
    second: str


@dataclass(frozen=True, slots=True)
class NoReport:
    """No report was given."""


@dataclass(frozen=True, slots=True)
class NotOfItsCommit:
    """The source that a run recorded is not the tree of the commit that it names, or git cannot tell."""

    path: str
    commit: str
    cause: GitFailed | SourceDiffers


type CollectError = ReportUnreadable | CommitUnknown | CommitsDiffer | NoReport | NotOfItsCommit


@dataclass(frozen=True, slots=True)
class CheckedOut:
    """CI checked out the commit for the run."""


@dataclass(frozen=True, slots=True)
class Recorded:
    """The run recorded the blob id of each source file."""

    files: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class _Report:
    path: str
    commit: str
    run: RunFacts
    source: CheckedOut | Recorded
    verdicts: tuple[tuple[str, Verdict], ...]


_WORST_FIRST: Final = (
    Verdict.RED,
    Verdict.SETUP_FAILED,
    Verdict.INCONCLUSIVE,
    Verdict.NOT_EXERCISED,
    Verdict.AMBER,
    Verdict.GREEN,
)


def worst(first: Verdict, second: Verdict) -> Verdict:
    """The worse of two verdicts of one proof."""
    return min(first, second, key=_WORST_FIRST.index)


def _is_commit(text: str) -> bool:
    return len(text) >= SHORTEST_COMMIT and all(character in '0123456789abcdef' for character in text)


def _parse_report(path: Path, document: Mapping[str, Any]) -> _Report:
    """Read either form of a report. Raises ``KeyError``, ``TypeError`` or ``ValueError`` for another form."""
    if 'entries' in document:
        found = tuple((str(item['id']), Verdict(item['verdict'])) for item in document['entries'])
        name = f'faults/run {document["run_id"]}'
        source: CheckedOut | Recorded = Recorded({str(file): str(blob) for file, blob in document['source'].items()})
    else:
        found = tuple((str(item['row']), Verdict(item['verdict'])) for item in document['rows'])
        name, source = str(document['ci_run_url']), CheckedOut()
    run = RunFacts(source=name, profile=str(document['profile']), date=str(document['started_at'])[:10])
    return _Report(path=str(path), commit=str(document['git_sha']), run=run, source=source, verdicts=found)


def _read_report(path: Path) -> Outcome[_Report, ReportUnreadable | CommitUnknown]:
    try:
        report = _parse_report(path, json.loads(path.read_text(encoding='utf-8')))
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
        return Err(ReportUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
    if not _is_commit(report.commit):
        return Err(CommitUnknown(path=report.path, found=report.commit))
    return Ok(report)


def _of_its_commit(report: _Report, repo_root: Path) -> Outcome[None, NotOfItsCommit]:
    match report.source:
        case CheckedOut():
            return Ok(None)
        case Recorded(files=files):
            compared = compare_source(repo_root, report.commit, files)
            if isinstance(compared, Err):
                return Err(NotOfItsCommit(path=report.path, commit=report.commit, cause=compared.error))
            return Ok(None)
        case _ as unreachable:
            assert_never(unreachable)


def collect(paths: Sequence[Path], repo_root: Path) -> Outcome[Results, CollectError]:
    """Join the reports of one commit of the repository. Two results of one proof in one profile give the worse one. Writes nothing."""
    reports: list[_Report] = []
    for path in paths:
        read = _read_report(path)
        if isinstance(read, Err):
            return Err(read.error)
        reports.append(read.value)
    if not reports:
        return Err(NoReport())
    longest = max(reports, key=lambda report: len(report.commit))
    for report in reports:
        if not longest.commit.startswith(report.commit):
            return Err(CommitsDiffer(longest.path, longest.commit, report.path, report.commit))
        checked = _of_its_commit(report, repo_root)
        if isinstance(checked, Err):
            return Err(checked.error)
    verdicts: dict[str, dict[str, Verdict]] = {}
    for report in reports:
        for proof, verdict in report.verdicts:
            by_profile = verdicts.setdefault(proof, {})
            before = by_profile.get(report.run.profile, verdict)
            by_profile[report.run.profile] = worst(before, verdict)
    runs = tuple(sorted({report.run for report in reports}, key=lambda run: (run.date, run.source, run.profile)))
    return Ok(Results(commit=longest.commit, runs=runs, verdicts=verdicts))


def results_text(results: Results) -> str:
    """The text of the results file."""
    document = {
        'version': RESULTS_VERSION,
        'commit': results.commit,
        'runs': [{'source': run.source, 'profile': run.profile, 'date': run.date} for run in results.runs],
        'verdicts': {
            proof: {profile: verdict.value for profile, verdict in sorted(by_profile.items())}
            for proof, by_profile in sorted(results.verdicts.items())
        },
    }
    return json.dumps(document, indent=1, ensure_ascii=False) + '\n'


def load_results(path: Path) -> Outcome[Results, ReportUnreadable]:
    """Read the results file that ``results_text`` wrote."""
    try:
        document = json.loads(path.read_text(encoding='utf-8'))
        if document['version'] != RESULTS_VERSION:
            return Err(ReportUnreadable(path=str(path), cause=f'version {document["version"]!r} is not {RESULTS_VERSION}'))
        runs = tuple(RunFacts(source=run['source'], profile=run['profile'], date=run['date']) for run in document['runs'])
        verdicts = {
            proof: {profile: Verdict(verdict) for profile, verdict in by_profile.items()}
            for proof, by_profile in document['verdicts'].items()
        }
        return Ok(Results(commit=document['commit'], runs=runs, verdicts=verdicts))
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
        return Err(ReportUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
