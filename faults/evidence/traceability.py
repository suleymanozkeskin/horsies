"""Checks that every released promise, claim, allowlist entry, and guarantee doc link traces cleanly."""

from __future__ import annotations

import re
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal, assert_never

from faults.evidence.claims import Claims
from faults.runner.model import Err, Manifest, Ok, Outcome

PromiseStatus = Literal['released', 'planned', 'retired']

_PROMISE_STATUSES: Final = frozenset(('released', 'planned', 'retired'))
_UNPROVEN_KEYS: Final = frozenset(('id', 'reason', 'issue'))
_GUARANTEE_LINK: Final = re.compile(r'#(guarantee-[^\s)\]\'"`<>]*)', re.IGNORECASE)
_SKIPPED_DOCS: Final = frozenset(('changelog.md',))


@dataclass(frozen=True, slots=True)
class Promise:
    """One promise from ``spec/model/promises.toml``."""

    id: str
    status: PromiseStatus


@dataclass(frozen=True, slots=True)
class UnprovenEntry:
    """One released promise that has no claim in ``spec/model/guarantees.toml`` yet."""

    id: str
    reason: str
    issue: str


@dataclass(frozen=True, slots=True)
class PromisesUnreadable:
    path: str
    cause: str


@dataclass(frozen=True, slots=True)
class AllowlistUnreadable:
    path: str
    cause: str


@dataclass(frozen=True, slots=True)
class DocsUnreadable:
    path: str
    cause: str


@dataclass(frozen=True, slots=True)
class ReleasedPromiseUnclaimed:
    """A released promise has neither a claim nor an allowlist entry."""

    promise: str


@dataclass(frozen=True, slots=True)
class StaleAllowlistEntry:
    """An allowlist entry is already claimed, not released, or unknown."""

    promise: str
    cause: str


@dataclass(frozen=True, slots=True)
class UnknownClaimPromise:
    """A claim names a promise id that is missing from ``promises.toml`` or retired."""

    claim: str
    promise: str


@dataclass(frozen=True, slots=True)
class ClaimWithoutPromises:
    """A claim names no promise id."""

    claim: str


@dataclass(frozen=True, slots=True)
class BrokenGuaranteeLink:
    """A docs link points to a ``#guarantee-<id>`` anchor that no claim has."""

    path: str
    anchor: str


type TraceProblem = (
    ReleasedPromiseUnclaimed
    | StaleAllowlistEntry
    | UnknownClaimPromise
    | ClaimWithoutPromises
    | BrokenGuaranteeLink
)


def trace_problem_text(problem: TraceProblem) -> str:
    match problem:
        case ReleasedPromiseUnclaimed(promise=promise):
            return f'released promise {promise} has no claim in guarantees.toml and no entry in unproven-promises.toml'
        case StaleAllowlistEntry(promise=promise, cause=cause):
            return f'unproven-promises.toml entry {promise} is stale: {cause}'
        case UnknownClaimPromise(claim=claim, promise=promise):
            return f'claim {claim} names unknown or retired promise {promise}'
        case ClaimWithoutPromises(claim=claim):
            return f'claim {claim} names no promise id'
        case BrokenGuaranteeLink(path=path, anchor=anchor):
            return f'{path} links to #{anchor}, which no claim has'
        case _ as unreachable:
            assert_never(unreachable)


def _non_empty_line(item: Mapping[str, Any], key: str) -> str:
    value = item[key]
    if not isinstance(value, str) or '\n' in value or not value.strip():
        raise ValueError(f'{key} is not a non-empty text of one line: {value!r}')
    return value


def load_promises(path: Path) -> Outcome[tuple[Promise, ...], PromisesUnreadable]:
    """Read promise ids and statuses from ``spec/model/promises.toml``."""
    try:
        document = tomllib.loads(path.read_text(encoding='utf-8'))
        rows = document['promises']
        if not isinstance(rows, list):
            raise ValueError('promises is not a list')
        parsed: list[Promise] = []
        for row in rows:
            status = _non_empty_line(row, 'status')
            if status not in _PROMISE_STATUSES:
                raise ValueError(f'unknown status {status!r}')
            typed: PromiseStatus = 'released' if status == 'released' else 'planned' if status == 'planned' else 'retired'
            parsed.append(Promise(id=_non_empty_line(row, 'id'), status=typed))
    except (OSError, KeyError, TypeError, ValueError) as error:
        return Err(PromisesUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
    ids = [item.id for item in parsed]
    if repeated := sorted({name for name in ids if ids.count(name) > 1}):
        return Err(PromisesUnreadable(path=str(path), cause=f'repeated promises {repeated}'))
    return Ok(tuple(parsed))


def _unproven_entry(item: Mapping[str, Any]) -> UnprovenEntry:
    if unknown := set(item) - _UNPROVEN_KEYS:
        raise ValueError(f'unknown keys {sorted(unknown)}')
    if missing := _UNPROVEN_KEYS - set(item):
        raise ValueError(f'missing keys {sorted(missing)}')
    return UnprovenEntry(
        id=_non_empty_line(item, 'id'),
        reason=_non_empty_line(item, 'reason'),
        issue=_non_empty_line(item, 'issue'),
    )


def load_unproven(path: Path) -> Outcome[tuple[UnprovenEntry, ...], AllowlistUnreadable]:
    """Read the shrinking allowlist of released promises that have no claim yet."""
    try:
        document = tomllib.loads(path.read_text(encoding='utf-8'))
        if unknown := set(document) - {'unproven'}:
            raise ValueError(f'unknown top-level keys {sorted(unknown)}')
        rows = document['unproven']
        if not isinstance(rows, list):
            raise ValueError('unproven is not a list')
        parsed = tuple(_unproven_entry(row) for row in rows)
    except (OSError, KeyError, TypeError, ValueError) as error:
        return Err(AllowlistUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
    ids = [item.id for item in parsed]
    if repeated := sorted({name for name in ids if ids.count(name) > 1}):
        return Err(AllowlistUnreadable(path=str(path), cause=f'repeated entries {repeated}'))
    return Ok(parsed)


def _raise_os_error(error: OSError) -> None:
    raise error


def doc_guarantee_links(docs_root: Path) -> Outcome[tuple[tuple[str, str], ...], DocsUnreadable]:
    """Every ``#guarantee-<id>`` link under ``docs_root``, excluding ``changelog.md``."""
    found: list[tuple[str, str]] = []
    markdown_files = 0
    try:
        if not docs_root.is_dir():
            return Err(DocsUnreadable(path=str(docs_root), cause='directory does not exist'))
        for directory, dirs, files in docs_root.walk(on_error=_raise_os_error):
            dirs.sort()
            for name in sorted(files):
                if not name.endswith(('.md', '.mdx')):
                    continue
                file = directory / name
                relative = file.relative_to(docs_root).as_posix()
                if relative in _SKIPPED_DOCS:
                    continue
                markdown_files += 1
                text = file.read_text(encoding='utf-8')
                for match in _GUARANTEE_LINK.finditer(text):
                    found.append((relative, match.group(1)))
    except (OSError, UnicodeDecodeError) as error:
        return Err(DocsUnreadable(path=str(docs_root), cause=f'{type(error).__name__}: {error}'))
    if markdown_files == 0:
        return Err(DocsUnreadable(path=str(docs_root), cause='no markdown files found'))
    return Ok(tuple(found))


def _evidenced_by_manifest(claims: Claims, manifest: Manifest) -> frozenset[str]:
    id_to_guarantees: dict[str, set[str]] = {}
    for entry in manifest.entries:
        id_to_guarantees.setdefault(entry.id, set()).add(entry.guarantee)
    cited: set[str] = set()
    for claim in claims.claims:
        for proof in claim.proofs.values():
            cited.update(proof.tests)
            cited.update(proof.rows)
    for fault in claims.faults:
        cited.update(fault.rows)
    evidenced: set[str] = set()
    for test_id in cited:
        evidenced.update(id_to_guarantees.get(test_id, ()))
    return frozenset(evidenced)


def _check_allowlist(
    by_id: Mapping[str, Promise],
    claimed: frozenset[str],
    evidenced: frozenset[str],
    unproven: Sequence[UnprovenEntry],
) -> list[TraceProblem]:
    found: list[TraceProblem] = []
    for entry in unproven:
        promise = by_id.get(entry.id)
        if promise is None:
            found.append(StaleAllowlistEntry(entry.id, 'not in promises.toml'))
        elif promise.status != 'released':
            found.append(StaleAllowlistEntry(entry.id, f'status is {promise.status}, not released'))
        elif entry.id in claimed:
            found.append(StaleAllowlistEntry(entry.id, 'already claimed in guarantees.toml'))
        elif entry.id in evidenced:
            found.append(StaleAllowlistEntry(entry.id, 'already evidenced via manifest.toml in guarantees.toml'))
    return found


def trace_problems(
    promises: Sequence[Promise],
    claims: Claims,
    unproven: Sequence[UnprovenEntry],
    links: Sequence[tuple[str, str]],
    manifest: Manifest,
) -> tuple[TraceProblem, ...]:
    """Every traceability violation across released promises, claims, allowlist, and docs links."""
    by_id = {promise.id: promise for promise in promises}
    found: list[TraceProblem] = []
    claimed_ids: set[str] = set()
    for claim in claims.claims:
        if not claim.promises:
            found.append(ClaimWithoutPromises(claim.id))
        for promise_id in claim.promises:
            claimed_ids.add(promise_id)
            promise = by_id.get(promise_id)
            if promise is None or promise.status == 'retired':
                found.append(UnknownClaimPromise(claim.id, promise_id))
    claimed = frozenset(claimed_ids)
    evidenced = _evidenced_by_manifest(claims, manifest)
    allowlisted = frozenset(entry.id for entry in unproven)
    for promise in promises:
        if promise.status == 'released' and promise.id not in claimed and promise.id not in evidenced and promise.id not in allowlisted:
            found.append(ReleasedPromiseUnclaimed(promise.id))
    found.extend(_check_allowlist(by_id, claimed, evidenced, unproven))
    valid_anchors = frozenset(f'guarantee-{claim.id}' for claim in claims.claims)
    for path, anchor in links:
        if anchor not in valid_anchors:
            found.append(BrokenGuaranteeLink(path, anchor))
    return tuple(dict.fromkeys(found))
