"""Proof manifest loader, resolver, safety guard, and dispatcher for ``faults/run``."""

from __future__ import annotations

from faults.runner.manifest import (
    cell_kinds_by_cell,
    derive_cell_kind,
    load_manifest,
    select_entries,
)
from faults.runner.model import (
    CellKind,
    CellRollup,
    ClientKind,
    EntryResult,
    EntrySelector,
    Err,
    GuaranteeRollup,
    Manifest,
    ManifestEntry,
    Ok,
    Outcome,
    Requirement,
    RunnerKind,
    SelectAll,
    SelectClient,
    SelectGuarantee,
    Verdict,
)
from faults.runner.report import build_rollups, rollup_verdicts, write_run_report
from faults.runner.safety import validate_execution_safety

__all__ = [
    'CellKind',
    'CellRollup',
    'ClientKind',
    'EntryResult',
    'EntrySelector',
    'Err',
    'GuaranteeRollup',
    'Manifest',
    'ManifestEntry',
    'Ok',
    'Outcome',
    'Requirement',
    'RunnerKind',
    'SelectAll',
    'SelectClient',
    'SelectGuarantee',
    'Verdict',
    'build_rollups',
    'cell_kinds_by_cell',
    'derive_cell_kind',
    'load_manifest',
    'rollup_verdicts',
    'select_entries',
    'validate_execution_safety',
    'write_run_report',
]
