"""Verdict rollup and JSON + Markdown report writer for ``faults/run``."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

from faults.runner.manifest import derive_cell_kind
from faults.runner.model import CellRollup, EntryResult, GuaranteeRollup, Verdict

# Conservative rollup severity order (worst case wins).
VERDICT_SEVERITY: Final[dict[Verdict, int]] = {
    Verdict.GREEN: 0,
    Verdict.AMBER: 1,
    Verdict.NOT_EXERCISED: 2,
    Verdict.INCONCLUSIVE: 3,
    Verdict.SETUP_FAILED: 4,
    Verdict.RED: 5,
}


def rollup_verdicts(verdicts: Sequence[Verdict]) -> Verdict:
    """Combine a sequence of verdicts using worst-case-wins priority. Pure."""
    if not verdicts:
        return Verdict.NOT_EXERCISED
    return max(verdicts, key=lambda v: VERDICT_SEVERITY[v])


def build_rollups(
    results: Sequence[EntryResult],
) -> tuple[list[CellRollup], list[GuaranteeRollup]]:
    """Roll up entry verdicts to per-cell and per-guarantee verdicts. Pure."""
    entries_by_cell: dict[str, list[EntryResult]] = {}
    cell_order: list[str] = []
    for res in results:
        if res.cell not in entries_by_cell:
            entries_by_cell[res.cell] = []
            cell_order.append(res.cell)
        entries_by_cell[res.cell].append(res)

    cell_rollups: list[CellRollup] = []
    for cell in cell_order:
        cell_entries = entries_by_cell[cell]
        verdicts = [e.verdict for e in cell_entries]
        counts = dict(sorted(Counter(v.value for v in verdicts).items()))
        cell_rollups.append(
            CellRollup(
                cell=cell,
                guarantee=cell_entries[0].guarantee,
                kind=derive_cell_kind(cell_entries),
                verdict=rollup_verdicts(verdicts),
                entry_count=len(cell_entries),
                verdict_counts=counts,
            ),
        )

    cells_by_guarantee: dict[str, list[CellRollup]] = {}
    entries_by_guarantee: dict[str, list[EntryResult]] = {}
    guarantee_order: list[str] = []
    for cr in cell_rollups:
        if cr.guarantee not in cells_by_guarantee:
            cells_by_guarantee[cr.guarantee] = []
            entries_by_guarantee[cr.guarantee] = []
            guarantee_order.append(cr.guarantee)
        cells_by_guarantee[cr.guarantee].append(cr)
    for res in results:
        entries_by_guarantee[res.guarantee].append(res)

    guarantee_rollups: list[GuaranteeRollup] = []
    for g in guarantee_order:
        g_cells = cells_by_guarantee[g]
        g_entries = entries_by_guarantee[g]
        counts = dict(sorted(Counter(c.verdict.value for c in g_cells).items()))
        guarantee_rollups.append(
            GuaranteeRollup(
                guarantee=g,
                verdict=rollup_verdicts([c.verdict for c in g_cells]),
                cell_count=len(g_cells),
                entry_count=len(g_entries),
                verdict_counts=counts,
            ),
        )

    return cell_rollups, guarantee_rollups


@dataclass(frozen=True, slots=True)
class RunReportMetadata:
    run_id: str
    git_sha: str
    selector: str
    profile: str
    started_at: str
    finished_at: str
    source: Mapping[str, str]
    """The git blob id of each source file that the run ran, by its path."""
    ci_run_url: str = ''
    runner_image: str = ''
    postgres_version: str = ''
    build_kind: str = ''


def run_environment_facts(env: Mapping[str, str]) -> dict[str, str]:
    """Read optional CI run facts from the environment. Pure."""
    ci_run_url = env.get('FAULT_CI_RUN_URL', '').strip()
    if not ci_run_url:
        server = env.get('GITHUB_SERVER_URL', '').strip().rstrip('/')
        repository = env.get('GITHUB_REPOSITORY', '').strip().strip('/')
        run_id = env.get('GITHUB_RUN_ID', '').strip()
        if server and repository and run_id:
            ci_run_url = f'{server}/{repository}/actions/runs/{run_id}'
    runner_image = env.get('RUNNER_IMAGE', '').strip()
    if not runner_image:
        image_os = env.get('ImageOS', '').strip()
        image_version = env.get('ImageVersion', '').strip()
        runner_image = f'{image_os} {image_version}'.strip() if image_os else ''
    return {
        'ci_run_url': ci_run_url,
        'runner_image': runner_image,
        'postgres_version': env.get('FAULT_POSTGRES_VERSION', '').strip(),
        'build_kind': env.get('FAULT_BUILD_KIND', '').strip(),
    }


def write_run_report(
    out_dir: Path,
    *,
    metadata: RunReportMetadata,
    results: Sequence[EntryResult],
) -> tuple[Path, Path]:
    """Write ``report.json`` and ``report.md`` under ``out_dir``, and the full output of each test that did not pass.

    ``detail`` holds only the end of the output. The file ``output_file`` of an entry holds all of it."""
    out_dir.mkdir(parents=True, exist_ok=True)
    cell_rollups, guarantee_rollups = build_rollups(results)

    entry_counts = dict(sorted(Counter(r.verdict.value for r in results).items()))
    cell_counts = dict(sorted(Counter(c.verdict.value for c in cell_rollups).items()))
    guarantee_counts = dict(sorted(Counter(g.verdict.value for g in guarantee_rollups).items()))

    def _serialize_entry(number: int, r: EntryResult) -> dict[str, Any]:
        d = asdict(r)
        output = d.pop('output')
        if output and r.verdict is not Verdict.GREEN:
            d['output_file'] = f'outputs/{number:03}.txt'
            path = out_dir / d['output_file']
            path.parent.mkdir(exist_ok=True)
            path.write_text(f'{r.id}\n\n{output}', encoding='utf-8')
        d['client'] = r.client.value
        d['runner'] = r.runner.value
        d['kind'] = r.kind.value
        d['verdict'] = r.verdict.value
        d['missing_requirements'] = list(r.missing_requirements)
        return d

    payload: dict[str, Any] = {
        'run_id': metadata.run_id,
        'git_sha': metadata.git_sha,
        'selector': metadata.selector,
        'profile': metadata.profile,
        'started_at': metadata.started_at,
        'finished_at': metadata.finished_at,
    }
    for key, value in (
        ('ci_run_url', metadata.ci_run_url),
        ('runner_image', metadata.runner_image),
        ('postgres_version', metadata.postgres_version),
        ('build_kind', metadata.build_kind),
    ):
        if value:
            payload[key] = value
    payload.update(
        {
            'summary': {
                'guarantees': len(guarantee_rollups),
                'cells': len(cell_rollups),
                'entries': len(results),
                'guarantee_verdicts': guarantee_counts,
                'cell_verdicts': cell_counts,
                'entry_verdicts': entry_counts,
            },
            'guarantees': [
                {
                    'guarantee': g.guarantee,
                    'verdict': g.verdict.value,
                    'cell_count': g.cell_count,
                    'entry_count': g.entry_count,
                    'verdict_counts': g.verdict_counts,
                }
                for g in guarantee_rollups
            ],
            'cells': [
                {
                    'cell': c.cell,
                    'guarantee': c.guarantee,
                    'kind': c.kind.value,
                    'verdict': c.verdict.value,
                    'entry_count': c.entry_count,
                    'verdict_counts': c.verdict_counts,
                }
                for c in cell_rollups
            ],
            'entries': [_serialize_entry(number, r) for number, r in enumerate(results, start=1)],
            'source': dict(sorted(metadata.source.items())),
        },
    )

    json_path = out_dir / 'report.json'
    json_path.write_text(json.dumps(payload, indent=2) + '\n', encoding='utf-8')

    md_lines: list[str] = [
        '# Perennial Proof Matrix Run Report',
        '',
        f'- **Run ID:** `{metadata.run_id}`',
        f'- **Commit:** `{metadata.git_sha or "unknown"}`',
        f'- **Selector:** `{metadata.selector}`',
        f'- **Profile:** `{metadata.profile}`',
        f'- **Started:** `{metadata.started_at}`',
        f'- **Finished:** `{metadata.finished_at}`',
        *[
            f'- **{label}:** {value}'
            for label, value in (
                ('CI Run', metadata.ci_run_url),
                ('Runner', metadata.runner_image),
                ('PostgreSQL', metadata.postgres_version),
                ('Build', metadata.build_kind),
            )
            if value
        ],
        '',
        '## Summary',
        '',
        f'- Guarantees: `{len(guarantee_rollups)}` ({guarantee_counts})',
        f'- Cells: `{len(cell_rollups)}` ({cell_counts})',
        f'- Entries: `{len(results)}` ({entry_counts})',
        '',
        '## Per-Guarantee Rollup',
        '',
        '| Guarantee | Verdict | Cells | Entries | Cell Verdicts |',
        '| --- | --- | --- | --- | --- |',
    ]
    for g in guarantee_rollups:
        vc = ', '.join(f'{k}={v}' for k, v in g.verdict_counts.items())
        md_lines.append(
            f'| `{g.guarantee}` | **{g.verdict.value}** | {g.cell_count} | {g.entry_count} | {vc} |',
        )

    md_lines.extend(
        [
            '',
            '## Per-Cell Rollup',
            '',
            '| Cell | Guarantee | Kind | Verdict | Entries | Entry Verdicts |',
            '| --- | --- | --- | --- | --- | --- |',
        ],
    )
    for c in cell_rollups:
        vc = ', '.join(f'{k}={v}' for k, v in c.verdict_counts.items())
        md_lines.append(
            f'| `{c.cell}` | `{c.guarantee}` | `{c.kind.value}` | **{c.verdict.value}** | {c.entry_count} | {vc} |',
        )

    md_lines.extend(
        [
            '',
            '## Per-Entry Results',
            '',
            '| Cell | Client | Runner | Kind | Verdict | Duration (s) | Proof / Detail |',
            '| --- | --- | --- | --- | --- | --- | --- |',
        ],
    )
    for r in results:
        detail = r.detail.replace('|', '\\|').replace('\n', ' ')
        md_lines.append(
            f'| `{r.cell}` | `{r.client.value}` | `{r.runner.value}` | `{r.kind.value}` | '
            f'**{r.verdict.value}** | {r.duration_s:.2f} | `{r.id}` — {detail} |',
        )
    md_lines.append('')

    md_path = out_dir / 'report.md'
    md_path.write_text('\n'.join(md_lines), encoding='utf-8')
    return json_path, md_path


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
