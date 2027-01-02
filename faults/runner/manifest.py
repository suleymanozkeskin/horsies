"""Loader, validator, and selector for ``faults/manifest.toml``."""

from __future__ import annotations

import re
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, assert_never, cast

from faults.runner.model import (
    CellKind,
    ClientKind,
    EntryResult,
    EntrySelector,
    Err,
    Manifest,
    ManifestEntry,
    Ok,
    Outcome,
    Requirement,
    RunnerKind,
    SelectAll,
    SelectClient,
    SelectGuarantee,
)

SUPPORTED_MANIFEST_VERSION: Final = 1
_HARNESS_ROW_ID_RE: Final = re.compile(r'[LB]\d+(?:[A-Z]|(?:-[a-zA-Z0-9]+)+)?')
# The judge policy keys of a harness row (read by .github/scripts/group_verify.py
# fault-plan): the verdict reasons of an INCONCLUSIVE on fast that a
# default-bounds row declares, and the documented limit of a row whose AMBER passes.
FAST_INCONCLUSIVE_REASONS_KEY: Final = 'fast_inconclusive_reasons'
AMBER_ALLOWED_KEY: Final = 'amber_allowed'
DOC_LIMIT_REF_KEY: Final = 'doc_limit_ref'
MAX_FAST_INCONCLUSIVE_REASONS: Final = 16
_VERDICT_REASON_RE: Final = re.compile(r'[a-z][a-z0-9_]{0,63}')
_DOC_LIMIT_REF_RE: Final = re.compile(r'[^\s:#]+#[a-z0-9][a-z0-9_-]*')
ALLOWED_ENTRY_KEYS: Final[frozenset[str]] = frozenset(
    {
        'cell',
        'guarantee',
        'client',
        'runner',
        'id',
        'requires',
        'kind',
        'cargo_features',
        'cargo_target',
        'cargo_manifest',
        'note',
        FAST_INCONCLUSIVE_REASONS_KEY,
        AMBER_ALLOWED_KEY,
        DOC_LIMIT_REF_KEY,
    },
)


@dataclass(frozen=True, slots=True)
class ManifestFileMissingError:
    path: Path
    message: str


@dataclass(frozen=True, slots=True)
class ManifestSyntaxError:
    path: Path
    message: str


@dataclass(frozen=True, slots=True)
class ManifestSchemaError:
    path: Path
    message: str


@dataclass(frozen=True, slots=True)
class UnknownGuaranteeError:
    requested: tuple[str, ...]
    known: tuple[str, ...]
    message: str


type ManifestError = ManifestFileMissingError | ManifestSyntaxError | ManifestSchemaError


def _parse_enum[EnumT: (ClientKind, RunnerKind, CellKind, Requirement)](
    enum_cls: type[EnumT],
    raw: Any,
    *,
    field_name: str,
    context: str,
) -> Outcome[EnumT, str]:
    if not isinstance(raw, str):
        return Err(f'{context}: {field_name} must be a string, got {type(raw).__name__}')
    try:
        return Ok(enum_cls(raw))
    except ValueError:
        allowed = ', '.join(m.value for m in enum_cls)
        return Err(f'{context}: unknown {field_name}={raw!r}; expected one of: {allowed}')


def _validate_id_format(
    runner: RunnerKind,
    entry_id: str,
    *,
    context: str,
) -> str | None:
    """Validate runner-specific ID shape. Returns error text or ``None``."""
    if not entry_id.strip():
        return f'{context}: id must be non-empty'
    match runner:
        case RunnerKind.HARNESS_ROW:
            if _HARNESS_ROW_ID_RE.fullmatch(entry_id) is None:
                return (
                    f'{context}: harness-row id must be L<number> or B<number> '
                    f'with optional suffix or segments, got {entry_id!r}'
                )
        case RunnerKind.PYTEST:
            if '::' not in entry_id and not entry_id.endswith('.py'):
                return f'{context}: pytest id must be <file>::<node_id> or a whole test <file>.py, got {entry_id!r}'
        case RunnerKind.CARGO:
            parts = entry_id.split()
            if len(parts) != 3 or parts[1] != '--exact':
                return (
                    f'{context}: cargo id must be "<crate> --exact <test_path>", '
                    f'got {entry_id!r}'
                )
        case RunnerKind.TS_E2E:
            if '::' not in entry_id:
                return f'{context}: ts-e2e id must be "<layer>::<test_title>", got {entry_id!r}'
        case RunnerKind.TS_UNIT:
            if '::' not in entry_id:
                return f'{context}: ts-unit id must be "<file>::<test_title>", got {entry_id!r}'
        case RunnerKind.MISSING:
            pass
        case _ as unreachable:
            assert_never(unreachable)
    return None


def _validate_cargo_manifest(raw: Any, *, context: str) -> str | None:
    """Validate ``cargo_manifest``: the repo-relative path of the ``Cargo.toml`` of a crate that the root workspace
    does not hold (its own ``[workspace]``). Returns error text or ``None``. Pure."""
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        return f'{context}: cargo_manifest must be a non-empty string if set'
    parts = raw.split('/')
    if raw.startswith('/') or '..' in parts or parts[-1] != 'Cargo.toml':
        return f'{context}: cargo_manifest must be a relative path that ends with Cargo.toml, got {raw!r}'
    return None


def _validate_fast_inconclusive_reasons(
    raw: Any,
    *,
    runner: RunnerKind,
    requires: Sequence[Requirement],
    context: str,
) -> Outcome[None, str]:
    """A harness row that requires ``profile=default-bounds`` lists 1 to
    ``MAX_FAST_INCONCLUSIVE_REASONS`` distinct verdict reason codes; no other entry lists any. Pure."""
    declares = runner is RunnerKind.HARNESS_ROW and Requirement.PROFILE_DEFAULT_BOUNDS in requires
    if raw is None:
        if declares:
            return Err(
                f'{context}: a harness row that requires profile=default-bounds must list '
                f'{FAST_INCONCLUSIVE_REASONS_KEY}',
            )
        return Ok(None)
    if not declares:
        return Err(
            f'{context}: {FAST_INCONCLUSIVE_REASONS_KEY} allowed only for runner="harness-row" '
            'with requires profile=default-bounds',
        )
    reasons: list[Any] = cast(list[Any], raw) if isinstance(raw, list) else []
    texts = [r for r in reasons if isinstance(r, str) and _VERDICT_REASON_RE.fullmatch(r)]
    if (
        not isinstance(raw, list)
        or not 1 <= len(reasons) <= MAX_FAST_INCONCLUSIVE_REASONS
        or len(texts) != len(reasons)
        or len(set(texts)) != len(texts)
    ):
        return Err(
            f'{context}: {FAST_INCONCLUSIVE_REASONS_KEY} must list 1 to '
            f'{MAX_FAST_INCONCLUSIVE_REASONS} distinct verdict reason codes, got {raw!r}',
        )
    return Ok(None)


def _validate_amber_policy(
    allowed: Any,
    doc_limit_ref: Any,
    *,
    runner: RunnerKind,
    context: str,
) -> Outcome[None, str]:
    """``amber_allowed = true`` with a ``path#anchor`` ``doc_limit_ref``, on a harness row only. Pure."""
    if allowed is None and doc_limit_ref is None:
        return Ok(None)
    if runner is not RunnerKind.HARNESS_ROW:
        return Err(f'{context}: {AMBER_ALLOWED_KEY}/{DOC_LIMIT_REF_KEY} allowed only for runner="harness-row"')
    if not isinstance(allowed, bool):
        return Err(f'{context}: {AMBER_ALLOWED_KEY} must be a boolean')
    if allowed and not (isinstance(doc_limit_ref, str) and _DOC_LIMIT_REF_RE.fullmatch(doc_limit_ref)):
        return Err(
            f'{context}: {AMBER_ALLOWED_KEY} = true needs {DOC_LIMIT_REF_KEY} as "path#heading-anchor", '
            f'got {doc_limit_ref!r}',
        )
    if not allowed and doc_limit_ref is not None:
        return Err(f'{context}: {DOC_LIMIT_REF_KEY} needs {AMBER_ALLOWED_KEY} = true')
    return Ok(None)


def load_manifest(path: Path) -> Outcome[Manifest, ManifestError]:
    """Load and validate ``faults/manifest.toml`` strictly (fail closed)."""
    if not path.is_file():
        return Err(
            ManifestFileMissingError(
                path=path,
                message=f'Manifest file not found: {path}',
            ),
        )
    try:
        raw_text = path.read_text(encoding='utf-8')
        data = tomllib.loads(raw_text)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        return Err(ManifestSyntaxError(path=path, message=f'Failed to parse {path}: {exc}'))

    version = data.get('version')
    if version != SUPPORTED_MANIFEST_VERSION:
        return Err(
            ManifestSchemaError(
                path=path,
                message=(
                    f'{path}: unsupported manifest version={version!r}; '
                    f'expected {SUPPORTED_MANIFEST_VERSION}'
                ),
            ),
        )

    raw_guarantees = data.get('guarantees')
    if not isinstance(raw_guarantees, list) or not raw_guarantees or not all(
        isinstance(g, str) and g.strip() for g in raw_guarantees
    ):
        return Err(
            ManifestSchemaError(
                path=path,
                message=f'{path}: top-level "guarantees" must be a non-empty list of strings',
            ),
        )
    guarantees = tuple(raw_guarantees)
    known_guarantees = set(guarantees)
    if len(known_guarantees) != len(guarantees):
        return Err(
            ManifestSchemaError(
                path=path,
                message=f'{path}: duplicate id in top-level "guarantees"',
            ),
        )

    raw_entries = data.get('entry')
    if not isinstance(raw_entries, list) or not raw_entries:
        return Err(
            ManifestSchemaError(
                path=path,
                message=f'{path}: manifest must contain at least one [[entry]] table',
            ),
        )

    entries: list[ManifestEntry] = []
    seen_keys: set[tuple[str, str, str, str, str | None, str | None]] = set()

    for idx, item in enumerate(raw_entries):
        context = f'{path}: entry[{idx}]'
        if not isinstance(item, dict):
            return Err(ManifestSchemaError(path=path, message=f'{context}: must be a table'))
        unknown_keys = sorted(set(item.keys()) - ALLOWED_ENTRY_KEYS)
        if unknown_keys:
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context}: unknown fields {unknown_keys}',
                ),
            )

        cell = item.get('cell')
        guarantee = item.get('guarantee')
        entry_id = item.get('id')
        if not isinstance(cell, str) or not cell.strip():
            return Err(ManifestSchemaError(path=path, message=f'{context}: cell must be a non-empty string'))
        if not isinstance(guarantee, str) or guarantee not in known_guarantees:
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): unknown guarantee {guarantee!r}',
                ),
            )
        if not isinstance(entry_id, str) or not entry_id.strip():
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): id must be a non-empty string',
                ),
            )

        client_res = _parse_enum(ClientKind, item.get('client'), field_name='client', context=f'{context} ({cell})')
        if isinstance(client_res, Err):
            return Err(ManifestSchemaError(path=path, message=client_res.error))
        runner_res = _parse_enum(RunnerKind, item.get('runner'), field_name='runner', context=f'{context} ({cell})')
        if isinstance(runner_res, Err):
            return Err(ManifestSchemaError(path=path, message=runner_res.error))
        kind_res = _parse_enum(CellKind, item.get('kind'), field_name='kind', context=f'{context} ({cell})')
        if isinstance(kind_res, Err):
            return Err(ManifestSchemaError(path=path, message=kind_res.error))

        if kind_res.value is CellKind.LINK and runner_res.value is RunnerKind.MISSING:
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=(
                        f'{context} ({cell}): kind="LINK" cannot use runner="missing" '
                        '(use kind="SUITE-GAP", "ROW", or "UNMAPPED" for unbuilt proofs)'
                    ),
                ),
            )

        id_err = _validate_id_format(runner_res.value, entry_id, context=f'{context} ({cell})')
        if id_err is not None:
            return Err(ManifestSchemaError(path=path, message=id_err))

        raw_reqs = item.get('requires', [])
        if not isinstance(raw_reqs, list):
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): requires must be a list of strings',
                ),
            )
        reqs: list[Requirement] = []
        for req_raw in raw_reqs:
            req_res = _parse_enum(
                Requirement,
                req_raw,
                field_name='requires[]',
                context=f'{context} ({cell})',
            )
            if isinstance(req_res, Err):
                return Err(ManifestSchemaError(path=path, message=req_res.error))
            reqs.append(req_res.value)

        match _validate_fast_inconclusive_reasons(
            item.get(FAST_INCONCLUSIVE_REASONS_KEY),
            runner=runner_res.value,
            requires=reqs,
            context=f'{context} ({cell})',
        ):
            case Err(error=reason_error):
                return Err(ManifestSchemaError(path=path, message=reason_error))
            case Ok():
                pass
        match _validate_amber_policy(
            item.get(AMBER_ALLOWED_KEY),
            item.get(DOC_LIMIT_REF_KEY),
            runner=runner_res.value,
            context=f'{context} ({cell})',
        ):
            case Err(error=amber_error):
                return Err(ManifestSchemaError(path=path, message=amber_error))
            case Ok():
                pass

        raw_features = item.get('cargo_features', [])
        if not isinstance(raw_features, list) or not all(isinstance(f, str) and f.strip() for f in raw_features):
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): cargo_features must be a list of non-empty strings',
                ),
            )
        cargo_target = item.get('cargo_target')
        if cargo_target is not None and (not isinstance(cargo_target, str) or not cargo_target.strip()):
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): cargo_target must be a non-empty string if set',
                ),
            )
        cargo_manifest = item.get('cargo_manifest')
        manifest_error = _validate_cargo_manifest(cargo_manifest, context=f'{context} ({cell})')
        if manifest_error is not None:
            return Err(ManifestSchemaError(path=path, message=manifest_error))
        if (raw_features or cargo_target is not None or cargo_manifest is not None) and (
            runner_res.value is not RunnerKind.CARGO
        ):
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=(
                        f'{context} ({cell}): cargo_features/cargo_target/cargo_manifest '
                        'allowed only for runner="cargo"'
                    ),
                ),
            )

        note = item.get('note', '')
        if not isinstance(note, str):
            return Err(ManifestSchemaError(path=path, message=f'{context} ({cell}): note must be a string'))

        dedup_key = (cell, client_res.value.value, runner_res.value.value, entry_id, cargo_target, cargo_manifest)
        if dedup_key in seen_keys:
            return Err(
                ManifestSchemaError(
                    path=path,
                    message=f'{context} ({cell}): duplicate entry {dedup_key}',
                ),
            )
        seen_keys.add(dedup_key)

        entries.append(
            ManifestEntry(
                cell=cell,
                guarantee=guarantee,
                client=client_res.value,
                runner=runner_res.value,
                id=entry_id,
                requires=tuple(reqs),
                kind=kind_res.value,
                cargo_features=tuple(raw_features),
                cargo_target=cargo_target,
                cargo_manifest=cargo_manifest,
                note=note,
                amber_allowed=item.get(AMBER_ALLOWED_KEY) is True,
            ),
        )

    return Ok(
        Manifest(
            version=SUPPORTED_MANIFEST_VERSION,
            guarantees=guarantees,
            entries=tuple(entries),
        ),
    )


def derive_cell_kind(entries: Sequence[ManifestEntry | EntryResult]) -> CellKind:
    """Derive a matrix cell's ``CellKind`` from every entry in that cell. Pure.

    Per-client rule (``fault-matrix/README.md``):
    - ``LINK`` only when every entry is a runnable link (``kind=LINK``, ``runner!=missing``).
    - If any entry has ``runner=missing`` with a gap kind (``SUITE-GAP`` or ``UNMAPPED``),
      the cell takes that gap kind (``UNMAPPED`` takes precedence over ``SUITE-GAP``).
    - ``ROW`` / ``ROW (CALIBRATION)`` cells keep their row kind when every entry is a row
      entry (``ROW`` / ``ROW (CALIBRATION)``, built or planned).
    """
    if not entries:
        raise ValueError('cannot derive CellKind from an empty entry sequence')

    missing_gap_kinds = {
        e.kind
        for e in entries
        if e.runner is RunnerKind.MISSING and e.kind in (CellKind.UNMAPPED, CellKind.SUITE_GAP)
    }
    if missing_gap_kinds:
        if CellKind.UNMAPPED in missing_gap_kinds:
            return CellKind.UNMAPPED
        return CellKind.SUITE_GAP

    row_kinds = {CellKind.ROW, CellKind.ROW_CALIBRATION}
    if all(e.kind in row_kinds for e in entries):
        if any(e.kind is CellKind.ROW_CALIBRATION for e in entries):
            return CellKind.ROW_CALIBRATION
        return CellKind.ROW

    if all(e.kind is CellKind.LINK and e.runner is not RunnerKind.MISSING for e in entries):
        return CellKind.LINK

    shapes = sorted({(e.runner.value, e.kind.value) for e in entries})
    raise ValueError(
        f'cannot derive CellKind for cell {entries[0].cell!r} from entries with shapes {shapes}',
    )


def cell_kinds_by_cell(
    entries: Sequence[ManifestEntry | EntryResult],
) -> dict[str, CellKind]:
    """Group ``entries`` by cell and derive each cell's ``CellKind`` from all its entries. Pure."""
    grouped: dict[str, list[ManifestEntry | EntryResult]] = {}
    for entry in entries:
        grouped.setdefault(entry.cell, []).append(entry)
    return {cell: derive_cell_kind(cell_entries) for cell, cell_entries in grouped.items()}


def select_entries(
    manifest: Manifest,
    selector: EntrySelector,
) -> Outcome[tuple[ManifestEntry, ...], UnknownGuaranteeError]:
    """Select entries for ``--guarantee``, ``--client``, or ``--all``. Pure."""
    match selector:
        case SelectGuarantee(guarantees=requested, client=client):
            known_set = set(manifest.guarantees)
            unknown = tuple(g for g in requested if g not in known_set)
            if unknown:
                return Err(
                    UnknownGuaranteeError(
                        requested=unknown,
                        known=manifest.guarantees,
                        message=(
                            f'Unknown guarantee(s): {", ".join(unknown)}. '
                            f'Known guarantees: {", ".join(manifest.guarantees)}'
                        ),
                    ),
                )
            wanted = set(requested)
            selected = [e for e in manifest.entries if e.guarantee in wanted]
            if client is not None:
                allowed = {client, ClientKind.CORE}
                selected = [e for e in selected if e.client in allowed]
            return Ok(tuple(selected))
        case SelectClient(client=client):
            allowed = {client, ClientKind.CORE}
            return Ok(tuple(e for e in manifest.entries if e.client in allowed))
        case SelectAll():
            return Ok(manifest.entries)
        case _ as unreachable:
            assert_never(unreachable)
