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
    runner_image: str = ''
    postgres_version: str = ''
    build_kind: str = ''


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


def _check_fact(key: str, value: str) -> str:
    if '\n' in value or '\r' in value or '|' in value:
        raise ValueError(f'{key} holds a newline or table pipe: {value!r}')
    return value


def _check_url(key: str, value: str) -> str:
    _check_fact(key, value)
    if value.startswith(('http://', 'https://')):
        if any(ch.isspace() for ch in value) or '(' in value or ')' in value:
            raise ValueError(f'{key} is not a clean URL: {value!r}')
        if value.endswith('/') or not value.rsplit('/', 1)[1]:
            raise ValueError(f'{key} has no final path part: {value!r}')
    return value


def _required_text(document: Mapping[str, Any], key: str) -> str:
    value = document[key]
    if not isinstance(value, str):
        raise ValueError(f'{key} is not a text: {value!r}')
    return _check_fact(key, value)


def _optional_text(document: Mapping[str, Any], key: str) -> str:
    value = document.get(key)
    if value is None:
        return ''
    if not isinstance(value, str):
        raise ValueError(f'{key} is not a text: {value!r}')
    return _check_fact(key, value.strip())


def _parse_report(path: Path, document: Mapping[str, Any]) -> _Report:
    """Read either form of a report. Raises ``KeyError``, ``TypeError`` or ``ValueError`` for another form."""
    if 'entries' in document:
        found = tuple((str(item['id']), Verdict(item['verdict'])) for item in document['entries'])
        name = _check_url('ci_run_url', _optional_text(document, 'ci_run_url') or f'faults/run {_required_text(document, "run_id")}')
        source: CheckedOut | Recorded = Recorded({str(file): str(blob) for file, blob in document['source'].items()})
    else:
        found = tuple((str(item['row']), Verdict(item['verdict'])) for item in document['rows'])
        name, source = _check_url('ci_run_url', _required_text(document, 'ci_run_url')), CheckedOut()
    run = RunFacts(
        source=name,
        profile=_required_text(document, 'profile'),
        date=_required_text(document, 'started_at')[:10],
        runner_image=_optional_text(document, 'runner_image'),
        postgres_version=_optional_text(document, 'postgres_version'),
        build_kind=_optional_text(document, 'build_kind'),
    )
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


def _join_unique(values: Sequence[str]) -> str:
    return ', '.join(sorted({value for value in values if value}))


def _merge_runs(reports: Sequence[_Report]) -> tuple[RunFacts, ...]:
    grouped: dict[tuple[str, str], list[RunFacts]] = {}
    for report in reports:
        grouped.setdefault((report.run.source, report.run.profile), []).append(report.run)
    merged: list[RunFacts] = []
    for (source, profile), members in grouped.items():
        merged.append(
            RunFacts(
                source=source,
                profile=profile,
                date=min(member.date for member in members),
                runner_image=_join_unique([member.runner_image for member in members]),
                postgres_version=_join_unique([member.postgres_version for member in members]),
                build_kind=_join_unique([member.build_kind for member in members]),
            ),
        )
    return tuple(sorted(merged, key=lambda run: (run.date, run.source, run.profile)))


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
    runs = _merge_runs(reports)
    return Ok(Results(commit=longest.commit, runs=runs, verdicts=verdicts))


def _run_dict(run: RunFacts) -> dict[str, str]:
    item = {'source': run.source, 'profile': run.profile, 'date': run.date}
    for key, value in (
        ('runner_image', run.runner_image),
        ('postgres_version', run.postgres_version),
        ('build_kind', run.build_kind),
    ):
        if value:
            item[key] = value
    return item


def results_text(results: Results) -> str:
    """The text of the results file."""
    document = {
        'version': RESULTS_VERSION,
        'commit': results.commit,
        'runs': [_run_dict(run) for run in results.runs],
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
        runs = tuple(
            RunFacts(
                source=_check_url('source', _required_text(run, 'source')),
                profile=_required_text(run, 'profile'),
                date=_required_text(run, 'date'),
                runner_image=_optional_text(run, 'runner_image'),
                postgres_version=_optional_text(run, 'postgres_version'),
                build_kind=_optional_text(run, 'build_kind'),
            )
            for run in document['runs']
        )
        verdicts = {
            proof: {profile: Verdict(verdict) for profile, verdict in by_profile.items()}
            for proof, by_profile in document['verdicts'].items()
        }
        return Ok(Results(commit=document['commit'], runs=runs, verdicts=verdicts))
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
        return Err(ReportUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
