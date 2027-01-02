"""Decides if the results prove what the claims file states."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import Final, assert_never

from faults.evidence.claims import Claims
from faults.evidence.results import Results
from faults.runner.model import Manifest, ManifestEntry, RunnerKind, Verdict

ROW_PROFILE: Final = 'default-bounds'
"""The profile that a fault row must have passed: it has the bounds of production."""


@dataclass(frozen=True, slots=True)
class NotInManifest:
    """A claim names a proof that no entry of the manifest has."""

    claim: str
    proof: str


@dataclass(frozen=True, slots=True)
class WrongClient:
    """A claim names a proof under a client that has no such entry."""

    claim: str
    proof: str
    client: str


@dataclass(frozen=True, slots=True)
class NoResult:
    """No report has a passing or a failing result of a proof."""

    claim: str
    proof: str


@dataclass(frozen=True, slots=True)
class NotPassed:
    """A proof has a result that does not pass."""

    claim: str
    proof: str
    profile: str
    verdict: Verdict


type Problem = NotInManifest | WrongClient | NoResult | NotPassed


def problem_text(problem: Problem) -> str:
    match problem:
        case NotInManifest(claim=claim, proof=proof):
            return f'{claim}: {proof} is not in the manifest'
        case WrongClient(claim=claim, proof=proof, client=client):
            return f'{claim}: {proof} is no entry of the client {client} or of the core'
        case NoResult(claim=claim, proof=proof):
            return f'{claim}: {proof} has no result'
        case NotPassed(claim=claim, proof=proof, profile=profile, verdict=verdict):
            return f'{claim}: {proof} is {verdict.value} in the profile {profile}'
        case _ as unreachable:
            assert_never(unreachable)


def _entries_by_id(manifest: Manifest) -> Mapping[str, tuple[ManifestEntry, ...]]:
    found: dict[str, tuple[ManifestEntry, ...]] = {}
    for entry in manifest.entries:
        found[entry.id] = (*found.get(entry.id, ()), entry)
    return found


def _proof_problems(claim: str, proof: str, entries: tuple[ManifestEntry, ...], results: Results) -> Iterator[Problem]:
    by_profile = results.verdicts.get(proof, {})
    amber_allowed = any(entry.amber_allowed for entry in entries)
    is_row = any(entry.runner is RunnerKind.HARNESS_ROW for entry in entries)
    passed: set[str] = set()
    failed = False
    for profile, verdict in by_profile.items():
        match verdict:
            case Verdict.GREEN:
                passed.add(profile)
            case Verdict.AMBER if amber_allowed:
                passed.add(profile)
            case Verdict.AMBER | Verdict.RED | Verdict.SETUP_FAILED:
                failed = True
                yield NotPassed(claim=claim, proof=proof, profile=profile, verdict=verdict)
            case Verdict.INCONCLUSIVE | Verdict.NOT_EXERCISED:
                pass
            case _ as unreachable:
                assert_never(unreachable)
    if not failed and (ROW_PROFILE not in passed if is_row else not passed):
        yield NoResult(claim=claim, proof=proof)


def problems(claims: Claims, manifest: Manifest, results: Results) -> tuple[Problem, ...]:
    """Every claimed proof that the results do not prove. Empty when the page may be written."""
    entries = _entries_by_id(manifest)
    found: list[Problem] = []
    for claim in claims.claims:
        for client, of_client in claim.proofs.items():
            for proof in (*of_client.tests, *of_client.rows):
                of_proof = entries.get(proof)
                if of_proof is None:
                    found.append(NotInManifest(claim=claim.id, proof=proof))
                    continue
                if not any(entry.client.value in (client.value, 'core') for entry in of_proof):
                    found.append(WrongClient(claim=claim.id, proof=proof, client=client.value))
                    continue
                found.extend(_proof_problems(claim.id, proof, of_proof, results))
    for fault in claims.faults:
        for row in fault.rows:
            of_row = entries.get(row)
            if of_row is None:
                found.append(NotInManifest(claim=fault.section, proof=row))
                continue
            found.extend(_proof_problems(fault.section, row, of_row, results))
    return tuple(dict.fromkeys(found))
