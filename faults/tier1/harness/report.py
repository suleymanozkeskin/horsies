"""Structured JSON + Markdown report recorder for fault-injection runs.

Verdict rubric (shared across all fault rows):
- ``GREEN``: Fault trigger was proven by external observables
  (recorded in ``fault_proof``), shared invariants passed (0 violations), and
  the row's durability property held under its documented precondition
  (including negative controls where the documented limit shows exactly as docs
  state it and nothing else fails).
- ``AMBER``: Fault trigger was proven (``fault_proof``) and shared
  invariants held (0 violations), and the row's invariant holds only with a
  limit explicitly stated in the public documentation at ``doc_limit_ref``. An
  undocumented limit or open defect is ``RED``, never ``AMBER``.
- ``RED``: Fault trigger was proven (``fault_proof``) and a durability
  invariant or shared invariant failed, an undocumented limit was observed, or
  an uncaught post-injection failure occurred.
- ``INCONCLUSIVE``: Fault injection ran, but external observables could not
  prove that the fault hit the required window or timing. Never reported as
  ``GREEN``.
- ``SETUP_FAILED``: Harness setup failed *before* fault injection started
  (pytest setup phase or pre-injection test body failure). Never recorded for
  post-injection failures.
- ``NOT_EXERCISED``: No run reached the fault (row not built, skipped due to
  missing host requirement, or a row precondition/retry budget did not reach
  fault injection).
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Final, Literal

DOC_LIMIT_REF_RE: Final = re.compile(r'^(?P<path>[^\s:#]+)#(?P<anchor>[a-z0-9][a-z0-9_-]*)$')
_MD_FENCE_RE: Final = re.compile(r'^\s*(`{3,}|~{3,})')
_MD_HEADING_RE: Final = re.compile(r'^(#{1,6})\s+(.+?)\s*#*\s*$')


def slugify_markdown_heading(title: str) -> str:
    """Convert a Markdown heading title to its GitHub/Starlight anchor slug. Pure."""
    cleaned = re.sub(r'[^\w\s-]', '', title.strip().lower())
    return re.sub(r'\s', '-', cleaned)


def markdown_heading_anchors(text: str) -> dict[str, bool]:
    """Return ``{anchor: has_non_empty_section_body}`` for every Markdown heading outside code fences. Pure."""
    lines = text.splitlines()
    headings: list[tuple[str, int]] = []
    in_fence = False
    fence_char = ''
    fence_len = 0

    for idx, line in enumerate(lines):
        fence_match = _MD_FENCE_RE.match(line)
        if fence_match is not None:
            marker = fence_match.group(1)
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len:
                in_fence = False
            continue
        if in_fence:
            continue
        heading_match = _MD_HEADING_RE.match(line)
        if heading_match is not None:
            slug = slugify_markdown_heading(heading_match.group(2))
            if slug:
                headings.append((slug, idx))

    anchors: dict[str, bool] = {}
    for pos, (slug, start_idx) in enumerate(headings):
        end_idx = headings[pos + 1][1] if (pos + 1) < len(headings) else len(lines)
        has_body = any(lines[i].strip() for i in range(start_idx + 1, end_idx))
        anchors[slug] = anchors.get(slug, False) or has_body
    return anchors


class Verdict(str, Enum):
    """Closed verdict vocabulary shared by every fault row and manifest entry."""

    GREEN = 'GREEN'
    AMBER = 'AMBER'
    RED = 'RED'
    INCONCLUSIVE = 'INCONCLUSIVE'
    SETUP_FAILED = 'SETUP_FAILED'
    NOT_EXERCISED = 'NOT_EXERCISED'


PROOF_REQUIRED_VERDICTS: Final[frozenset[Verdict]] = frozenset(
    {Verdict.GREEN, Verdict.AMBER, Verdict.RED},
)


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
    fault_proof: str | None = None
    doc_limit_ref: str | None = None
    invariant_violations: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class FailedRowTest:
    """A phase of a row's own test that failed in pytest, whatever verdict the row recorded before."""

    row: str
    phase: Literal['setup', 'call', 'teardown']
    reason: str


def validate_row_record(entry: RowRecord) -> None:
    """Enforce rubric invariants before recording a row.

    - ``GREEN``, ``AMBER``, and ``RED`` require a non-empty ``fault_proof``
      naming the external observable that proved the fault hit.
    - ``AMBER`` additionally requires ``doc_limit_ref`` citing ``path#heading-anchor``
      in the public docs.
    """
    if not isinstance(entry.verdict, Verdict):
        raise TypeError(
            f'{entry.row}: verdict must be a Verdict enum member, got {entry.verdict!r}',
        )
    if entry.verdict in PROOF_REQUIRED_VERDICTS:
        proof = (entry.fault_proof or '').strip()
        if not proof:
            raise ValueError(
                f'{entry.row}: {entry.verdict.value} verdict requires a non-empty '
                'fault_proof naming the external observable that proved the fault',
            )
    if entry.verdict is Verdict.AMBER:
        ref = (entry.doc_limit_ref or '').strip()
        if not ref or DOC_LIMIT_REF_RE.fullmatch(ref) is None:
            raise ValueError(
                f'{entry.row}: AMBER verdict requires doc_limit_ref in '
                f'"path#heading-anchor" form citing the documentation section that '
                f'states the limit, got {entry.doc_limit_ref!r} '
                '(undocumented limits must be recorded as RED)',
            )


class BaselineReporter:
    """Collects per-row results across the pytest session and writes artifacts."""

    def __init__(
        self,
        *,
        out_dir: Path,
        profile: str,
        liveness_bounds_note: str | None = None,
        report_title: str = 'Tier 1 Fault Harness Run Report',
    ) -> None:
        self._out_dir = out_dir
        self._profile = profile
        self._report_title = report_title
        self._liveness_bounds_note = liveness_bounds_note or (
            'Worker liveness regain_bound and owner_gone_span are derived from the profile '
            'database_outage_tolerance and connect_timeout (core/worker/src/worker/liveness/ride_through.rs); '
            'peers judge each owner by its recorded regain_bound + OWNER_GONE_MARGIN '
            '(core/worker/src/worker/recovery/owner_gone.rs).'
        )
        self._rows: dict[str, RowRecord] = {}
        self._failed_tests: list[FailedRowTest] = []
        self._started_at = datetime.now(timezone.utc).isoformat()
        self._out_dir.mkdir(parents=True, exist_ok=True)
        (self._out_dir / 'logs').mkdir(parents=True, exist_ok=True)

    @property
    def logs_dir(self) -> Path:
        return self._out_dir / 'logs'

    def has_row(self, row: str) -> bool:
        return row in self._rows

    def record(self, entry: RowRecord) -> None:
        validate_row_record(entry)
        self._rows[entry.row] = entry
        self.flush()

    def record_failed_test(self, failed: FailedRowTest) -> None:
        """Name a failed test in the report: the runner takes a passing verdict away from its row."""
        self._failed_tests.append(failed)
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

        serialized_rows: list[dict[str, Any]] = []
        for row in rows:
            data = asdict(row)
            data['verdict'] = row.verdict.value
            serialized_rows.append(data)

        payload = {
            'profile': self._profile,
            'git_sha': git_sha,
            'ci_run_url': ci_run_url,
            'started_at': self._started_at,
            'updated_at': datetime.now(timezone.utc).isoformat(),
            'liveness_bounds_note': self._liveness_bounds_note,
            'rows': serialized_rows,
            'failed_tests': [asdict(failed) for failed in self._failed_tests],
        }
        (self._out_dir / 'report.json').write_text(
            json.dumps(payload, indent=2, sort_keys=False) + '\n',
            encoding='utf-8',
        )

        lines: list[str] = [
            f'# {self._report_title}',
            '',
            f'- **Profile:** `{self._profile}`',
            f'- **Git SHA:** `{git_sha or "local"}`',
            f'- **CI Run:** {ci_run_url or "N/A"}',
            f'- **Updated:** `{payload["updated_at"]}`',
            '',
            f'> **Liveness bounds (`{self._profile}` profile):** {self._liveness_bounds_note}',
            '',
            '| Row | Fault | Invariant | Client(s) | Precondition | Result | Calibrated | Observation | CI Run |',
            '| --- | --- | --- | --- | --- | --- | --- | --- | --- |',
        ]
        ci_cell = f'[run]({ci_run_url})' if ci_run_url else 'N/A'
        for r in rows:
            cal = 'Yes' if r.calibrated else 'No'
            obs_text = (
                f'{r.summary} [doc: {r.doc_limit_ref}]'
                if r.doc_limit_ref
                else r.summary
            )
            obs = obs_text.replace('|', '\\|').replace('\n', ' ')
            lines.append(
                f'| {r.row} | {r.fault} | {r.invariant} | {r.clients} | '
                f'{r.precondition} | **{r.verdict.value}** | {cal} | {obs} | {ci_cell} |',
            )
        lines.append('')
        (self._out_dir / 'report.md').write_text('\n'.join(lines), encoding='utf-8')
