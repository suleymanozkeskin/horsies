"""Structured JSON + Markdown baseline matrix recorder for Tier 1 fault runs.

Verdict rubric (shared across all Tier 1 rows):
- ``GREEN``: Fault trigger was empirically verified, shared SQL invariants
  passed (0 violations), and the row's durability property held under its
  documented precondition (including when a negative control exercises a
  precondition violation to prove why the safe API is required, as in L9 9C).
- ``AMBER``: Fault trigger was empirically verified and Horsies internal SQL
  invariants held (0 violations), but the safe Horsies API still exhibits an
  inherent at-least-once limit or an open phase gap (e.g., L2 lost finalize /
  unfenced duplicate on SIGKILL; L5 zombie child executing unfenced writes
  after claim loss while parent is SIGSTOPd; L4 worker/reaper requiring
  supervisor restart on a brief DB restart).
- ``RED``: A durability invariant, shared SQL invariant, or post-fault check
  failed (e.g., L1 result lost past 3.5s fixed retries; L3 task failed
  WORKER_CRASHED with zero body execution on start_attempt reply RST; or an
  uncaught timeout/failure occurring after fault injection).
- ``INCONCLUSIVE``: Fault injection or its required timing/trigger precondition
  could not be proved in this profile or run (e.g., L7 under ``fast`` where
  compiled ``LIVENESS_REGAIN_BOUND=60s`` is unreachable; L3/L4/L9/L16 if the
  target fault window was missed). Never recorded as ``GREEN``.
- ``SETUP_FAILED``: Harness setup failed *before* fault injection started
  (pytest setup phase or pre-injection test body failure). Never recorded for
  post-injection failures.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

Verdict = Literal['GREEN', 'AMBER', 'RED', 'INCONCLUSIVE', 'SETUP_FAILED']


@dataclass(slots=True)
class RowRecord:
    row: str
    fault: str
    invariant: str
    clients: str
    precondition: str
    verdict: Verdict
    calibrated: bool
    summary: str
    duration_s: float
    invariants_ok: bool
    invariant_violations: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)


class BaselineReporter:
    """Collects per-row results across the pytest session and writes artifacts."""

    def __init__(self, *, out_dir: Path, profile: str) -> None:
        self._out_dir = out_dir
        self._profile = profile
        self._rows: dict[str, RowRecord] = {}
        self._started_at = datetime.now(timezone.utc).isoformat()
        self._out_dir.mkdir(parents=True, exist_ok=True)
        (self._out_dir / 'logs').mkdir(parents=True, exist_ok=True)

    @property
    def logs_dir(self) -> Path:
        return self._out_dir / 'logs'

    def has_row(self, row: str) -> bool:
        return row in self._rows

    def record(self, entry: RowRecord) -> None:
        self._rows[entry.row] = entry
        self.flush()

    def write_log(self, filename: str, content: str) -> None:
        (self.logs_dir / filename).write_text(content, encoding='utf-8')

    def ordered_rows(self) -> list[RowRecord]:
        def _sort_key(r: RowRecord) -> tuple[int, str]:
            digits = ''.join(ch for ch in r.row if ch.isdigit())
            return (int(digits) if digits else 999, r.row)

        return sorted(self._rows.values(), key=_sort_key)

    def flush(self) -> None:
        ci_run_url = os.environ.get('FAULT_CI_RUN_URL', '')
        git_sha = os.environ.get('FAULT_GIT_SHA', '')
        rows = self.ordered_rows()

        payload = {
            'profile': self._profile,
            'git_sha': git_sha,
            'ci_run_url': ci_run_url,
            'started_at': self._started_at,
            'updated_at': datetime.now(timezone.utc).isoformat(),
            'liveness_const_gap_note': (
                'LIVENESS_REGAIN_BOUND (60s) and OWNER_GONE_SPAN (75s) in '
                'core/src/worker/liveness.rs are compiled pub consts with no '
                'runtime override; the fast profile keeps product code untouched.'
            ),
            'rows': [asdict(r) for r in rows],
        }
        (self._out_dir / 'report.json').write_text(
            json.dumps(payload, indent=2, sort_keys=False) + '\n',
            encoding='utf-8',
        )

        lines: list[str] = [
            '# Tier 1 Fault Harness Run Report',
            '',
            f'- **Profile:** `{self._profile}`',
            f'- **Git SHA:** `{git_sha or "local"}`',
            f'- **CI Run:** {ci_run_url or "N/A"}',
            f'- **Updated:** `{payload["updated_at"]}`',
            '',
            '> **Constant gap note (`fast` profile):** `LIVENESS_REGAIN_BOUND` (60s) and '
            '`OWNER_GONE_SPAN` (75s) in `core/src/worker/liveness.rs` are compiled `pub const` '
            'values with no runtime override. Product code is unmodified in baseline runs.',
            '',
            '| Row | Fault | Invariant | Client(s) | Precondition | Result | Calibrated | Observation | CI Run |',
            '| --- | --- | --- | --- | --- | --- | --- | --- | --- |',
        ]
        ci_cell = f'[run]({ci_run_url})' if ci_run_url else 'N/A'
        for r in rows:
            cal = 'Yes' if r.calibrated else 'No'
            obs = r.summary.replace('|', '\\|').replace('\n', ' ')
            lines.append(
                f'| {r.row} | {r.fault} | {r.invariant} | {r.clients} | '
                f'{r.precondition} | **{r.verdict}** | {cal} | {obs} | {ci_cell} |'
            )
        lines.append('')
        (self._out_dir / 'report.md').write_text('\n'.join(lines), encoding='utf-8')
