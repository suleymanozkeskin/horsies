"""Reads ``spec/model/guarantees.toml``: what the guarantees page claims, written by a person."""

from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, NewType

from faults.runner.model import ClientKind, Err, Manifest, Ok, Outcome, RunnerKind

TestId = NewType('TestId', str)
RowId = NewType('RowId', str)

PROOF_CLIENTS: Final = (ClientKind.CORE, ClientKind.PYTHON, ClientKind.TYPESCRIPT, ClientKind.RUST)
"""The sources of a proof, in page order. A test of the core runs the engine that all clients share, so it counts for each client."""

_CLAIM_KEYS: Final = frozenset({'id', 'area', 'promises', 'guarantee', 'precondition', *(client.value for client in PROOF_CLIENTS)})
_PROOF_KEYS: Final = frozenset({'tests', 'rows', 'not_covered'})
_FAULT_KEYS: Final = frozenset({'section', 'fault', 'result', 'rows'})


@dataclass(frozen=True, slots=True)
class ClientProof:
    """What the tests and fault rows of one client prove of a claim."""

    tests: tuple[TestId, ...] = ()
    rows: tuple[RowId, ...] = ()
    not_covered: str = ''
    """The part of the claim, or the behaviour near it, that these tests do not check. Empty when they cover the whole claim."""


@dataclass(frozen=True, slots=True)
class Claim:
    """One guarantee of the page and the proofs that it names."""

    id: str
    area: str
    promises: tuple[str, ...]
    guarantee: str
    precondition: str
    proofs: Mapping[ClientKind, ClientProof]
    """A client that is not here has no proof."""


@dataclass(frozen=True, slots=True)
class FaultClaim:
    """One line of a fault table: a fault, what happened, and the rows of the harness that show it."""

    section: str
    fault: str
    result: str
    rows: tuple[RowId, ...]


@dataclass(frozen=True, slots=True)
class Claims:
    claims: tuple[Claim, ...]
    faults: tuple[FaultClaim, ...]


@dataclass(frozen=True, slots=True)
class ClaimsUnreadable:
    path: str
    cause: str


def _text(item: Mapping[str, Any], key: str) -> str:
    value = item[key]
    if not isinstance(value, str) or '\n' in value:
        raise ValueError(f'{key} is not a text of one line: {value!r}')
    return value


def _texts(item: Mapping[str, Any], key: str) -> tuple[str, ...]:
    value = item[key]
    if not isinstance(value, list) or not all(isinstance(part, str) for part in value):
        raise ValueError(f'{key} is not a list of texts: {value!r}')
    return tuple(value)


def _known_keys(item: Mapping[str, Any], known: frozenset[str]) -> None:
    if unknown := set(item) - known:
        raise ValueError(f'unknown keys {sorted(unknown)}')


def _client_proof(item: Mapping[str, Any]) -> ClientProof:
    _known_keys(item, _PROOF_KEYS)
    tests: tuple[TestId, ...] = ()
    rows: tuple[RowId, ...] = ()
    if 'tests' in item:
        tests = tuple(TestId(value) for value in _texts(item, 'tests'))
        if not tests:
            raise ValueError('a list of tests with no test: leave tests out')
    if 'rows' in item:
        rows = tuple(RowId(value) for value in _texts(item, 'rows'))
        if not rows:
            raise ValueError('a list of rows with no row: leave rows out')
    if not tests and not rows:
        raise ValueError('a client with no test or row: leave the client out')
    return ClientProof(tests=tests, rows=rows, not_covered=_text(item, 'not_covered'))


def _claim(item: Mapping[str, Any]) -> Claim:
    _known_keys(item, _CLAIM_KEYS)
    proofs = {client: _client_proof(item[client.value]) for client in PROOF_CLIENTS if client.value in item}
    if not proofs:
        raise ValueError(f'{item["id"]}: no proof')
    return Claim(
        id=_text(item, 'id'),
        area=_text(item, 'area'),
        promises=_texts(item, 'promises'),
        guarantee=_text(item, 'guarantee'),
        precondition=_text(item, 'precondition'),
        proofs=proofs,
    )


def _fault(item: Mapping[str, Any]) -> FaultClaim:
    _known_keys(item, _FAULT_KEYS)
    rows = tuple(RowId(value) for value in _texts(item, 'rows'))
    if not rows:
        raise ValueError(f'{item["fault"]}: no row')
    return FaultClaim(section=_text(item, 'section'), fault=_text(item, 'fault'), result=_text(item, 'result'), rows=rows)


def _check_kinds(claims: tuple[Claim, ...], faults: tuple[FaultClaim, ...], manifest: Manifest) -> list[str]:
    row_ids = {entry.id for entry in manifest.entries if entry.runner is RunnerKind.HARNESS_ROW}
    missing_ids = {entry.id for entry in manifest.entries if entry.runner is RunnerKind.MISSING}
    test_ids = {entry.id for entry in manifest.entries if entry.runner not in (RunnerKind.HARNESS_ROW, RunnerKind.MISSING)}
    wrong: list[str] = []
    for claim in claims:
        for client, proof in claim.proofs.items():
            for test in proof.tests:
                if test in missing_ids:
                    wrong.append(f'{claim.id}: {client.value}.tests holds unbuilt entry {test}')
                elif test in row_ids:
                    wrong.append(f'{claim.id}: {client.value}.tests holds fault row {test}')
            for row in proof.rows:
                if row in missing_ids:
                    wrong.append(f'{claim.id}: {client.value}.rows holds unbuilt entry {row}')
                elif row in test_ids:
                    wrong.append(f'{claim.id}: {client.value}.rows holds test {row}')
    for fault in faults:
        for row in fault.rows:
            if row in missing_ids:
                wrong.append(f'{fault.section}: rows holds unbuilt entry {row}')
            elif row in test_ids:
                wrong.append(f'{fault.section}: rows holds test {row}')
    return wrong


def load_claims(path: Path, manifest: Manifest) -> Outcome[Claims, ClaimsUnreadable]:
    """Read the claims file and check that tests and fault rows stand only in lists of their kind."""
    try:
        document = tomllib.loads(path.read_text(encoding='utf-8'))
        claims = tuple(_claim(item) for item in document['claim'])
        faults = tuple(_fault(item) for item in document['fault'])
    except (OSError, KeyError, TypeError, ValueError) as error:
        return Err(ClaimsUnreadable(path=str(path), cause=f'{type(error).__name__}: {error}'))
    ids = [claim.id for claim in claims]
    if repeated := sorted({name for name in ids if ids.count(name) > 1}):
        return Err(ClaimsUnreadable(path=str(path), cause=f'repeated claims {repeated}'))
    if wrong := _check_kinds(claims, faults, manifest):
        return Err(ClaimsUnreadable(path=str(path), cause='; '.join(wrong)))
    return Ok(Claims(claims=claims, faults=faults))
