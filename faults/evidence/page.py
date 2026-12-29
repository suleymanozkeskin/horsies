"""Writes the results into the marked blocks of the guarantees page. All other text of the page is written by a person."""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Final

from faults.evidence.claims import PROOF_CLIENTS, Claim, Claims
from faults.evidence.judge import ROW_PROFILE
from faults.evidence.results import Results
from faults.runner.model import ClientKind, Err, Manifest, Ok, Outcome, RunnerKind, Verdict

BLOCK: Final = re.compile(r'<!-- evidence: (?P<name>[^>]+?) -->\n.*?<!-- evidence end -->', re.DOTALL)

CLIENT_NAMES: Final[Mapping[ClientKind, str]] = {
    ClientKind.PYTHON: 'Python',
    ClientKind.TYPESCRIPT: 'TypeScript',
    ClientKind.RUST: 'Rust',
}


@dataclass(frozen=True, slots=True)
class BlocksDiffer:
    """The page and the claims file do not have the same blocks."""

    not_on_the_page: tuple[str, ...]
    unknown_on_the_page: tuple[str, ...]


def _names(ids: tuple[str, ...]) -> str:
    return ', '.join(f'`{name}`' for name in ids)


def _status(claim: Claim) -> str:
    proven = [f'{CLIENT_NAMES[client]} {len(claim.proofs[client])}' for client in PROOF_CLIENTS if claim.proofs.get(client)]
    without = [CLIENT_NAMES[client] for client in PROOF_CLIENTS if not claim.proofs.get(client)]
    word = 'Proven' if claim.not_covered == '' else 'Partly proven'
    no_proof = f' No proof: {", ".join(without)}.' if without else ''
    return f'{word}. Tests: {", ".join(proven)} ([index](#proof-{claim.id})).{no_proof}'


def _claims_table(claims: tuple[Claim, ...]) -> str:
    lines = [
        '| Id | Promise ids | Guarantee | Precondition | Proof | Not covered by the proof |',
        '| -- | -- | --------- | ------------ | ----- | ------------------------ |',
    ]
    for claim in claims:
        promises = _names(claim.promises) or '-'
        lines.append(
            f'| <a id="guarantee-{claim.id}"></a>`{claim.id}` | {promises} | {claim.guarantee} | {claim.precondition} | '
            f'{_status(claim)} | {claim.not_covered or "None"} |',
        )
    return '\n'.join(lines)


def _proof_index(claims: Claims) -> str:
    parts: list[str] = []
    for claim in claims.claims:
        parts.append(f'### Proof: {claim.id}\n\n<a id="proof-{claim.id}"></a>\n')
        for client in PROOF_CLIENTS:
            if proofs := claim.proofs.get(client):
                parts.append('\n'.join([f'{CLIENT_NAMES[client]}:', '', *(f'- `{proof}`: passed' for proof in proofs), '']))
    return '\n'.join(parts).rstrip('\n')


def _fault_table(claims: Claims, section: str, results: Results) -> str:
    lines = ['| Fault | What happened | Rows |', '| ----- | ------------- | ---- |']
    for fault in claims.faults:
        if fault.section != section:
            continue
        rows = ', '.join(
            f'`{row}` (`AMBER`)' if results.verdicts[row][ROW_PROFILE] is Verdict.AMBER else f'`{row}`' for row in fault.rows
        )
        lines.append(f'| {fault.fault} | {fault.result} | {rows} |')
    return '\n'.join(lines)


def _run_table(manifest: Manifest, results: Results) -> str:
    rows = {entry.id for entry in manifest.entries if entry.runner is RunnerKind.HARNESS_ROW}
    of_rows = Counter(by[ROW_PROFILE].value for proof, by in results.verdicts.items() if proof in rows and ROW_PROFILE in by)
    counts = ', '.join(f'{count} `{verdict}`' for verdict, count in sorted(of_rows.items())) or 'none'
    lines = [f'All results are from the commit `{results.commit}`.', '', '| Run | Profile | Date |', '| --- | ------- | ---- |']
    for run in results.runs:
        source = f'[{run.source.rsplit("/", 1)[1]}]({run.source})' if run.source.startswith('https://') else f'`{run.source}`'
        lines.append(f'| {source} | `{run.profile}` | {run.date} |')
    lines += ['', f'The fault rows in the profile `{ROW_PROFILE}`: {counts}.']
    return '\n'.join(lines)


def _manifest_counts(manifest: Manifest) -> str:
    runners = Counter(entry.runner.value for entry in manifest.entries)
    named = ', '.join(f'`{runner}` ({count})' for runner, count in sorted(runners.items()))
    return (
        f'`faults/manifest.toml` maps {len(manifest.guarantees)} promise ids to {len(manifest.entries)} proof entries. '
        f'An entry has a runner: {named}. The runner `missing` marks a proof that is not built: it reports `NOT_EXERCISED`.'
    )


def _blocks(claims: Claims, manifest: Manifest, results: Results) -> dict[str, Callable[[], str]]:
    blocks: dict[str, Callable[[], str]] = {
        'run': lambda: _run_table(manifest, results),
        'proofs': lambda: _proof_index(claims),
        'manifest': lambda: _manifest_counts(manifest),
    }
    for area in dict.fromkeys(claim.area for claim in claims.claims):
        of_area = tuple(claim for claim in claims.claims if claim.area == area)
        blocks[f'claims {area}'] = lambda of_area=of_area: _claims_table(of_area)
    for section in dict.fromkeys(fault.section for fault in claims.faults):
        blocks[f'faults {section}'] = lambda section=section: _fault_table(claims, section, results)
    return blocks


def write_page(page: str, claims: Claims, manifest: Manifest, results: Results) -> Outcome[str, BlocksDiffer]:
    """The page with each marked block written again. Call it only when ``judge.problems`` is empty."""
    blocks = _blocks(claims, manifest, results)
    on_page = [match['name'] for match in BLOCK.finditer(page)]
    if sorted(on_page) != sorted(blocks):
        missing = tuple(sorted(set(blocks) - set(on_page)))
        extra = tuple(sorted(name for name, count in Counter(on_page).items() if name not in blocks or count > 1))
        return Err(BlocksDiffer(not_on_the_page=missing, unknown_on_the_page=extra))
    return Ok(
        BLOCK.sub(lambda match: f'<!-- evidence: {match["name"]} -->\n\n{blocks[match["name"]]()}\n\n<!-- evidence end -->', page),
    )
