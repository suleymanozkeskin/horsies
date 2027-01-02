"""Typed data model for the proof manifest and ``faults/run`` dispatcher."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Generic, TypeVar

T = TypeVar('T')
E = TypeVar('E')


@dataclass(frozen=True, slots=True)
class Ok(Generic[T]):
    value: T


@dataclass(frozen=True, slots=True)
class Err(Generic[E]):
    error: E


type Outcome[OkT, ErrT] = Ok[OkT] | Err[ErrT]


class Verdict(str, Enum):
    """Closed six-state verdict rubric shared across rows and suite proofs."""

    GREEN = 'GREEN'
    AMBER = 'AMBER'
    RED = 'RED'
    INCONCLUSIVE = 'INCONCLUSIVE'
    SETUP_FAILED = 'SETUP_FAILED'
    NOT_EXERCISED = 'NOT_EXERCISED'


class ClientKind(str, Enum):
    """Target client family or shared core for a manifest entry."""

    PYTHON = 'python'
    RUST = 'rust'
    TYPESCRIPT = 'typescript'
    CORE = 'core'


class RunnerKind(str, Enum):
    """How ``faults/run`` resolves and executes one manifest entry."""

    HARNESS_ROW = 'harness-row'
    PYTEST = 'pytest'
    CARGO = 'cargo'
    TS_E2E = 'ts-e2e'
    TS_UNIT = 'ts-unit'
    MISSING = 'missing'


class CellKind(str, Enum):
    """Proof classification of a matrix cell."""

    ROW = 'ROW'
    ROW_CALIBRATION = 'ROW (CALIBRATION)'
    LINK = 'LINK'
    SUITE_GAP = 'SUITE-GAP'
    UNMAPPED = 'UNMAPPED'


class Requirement(str, Enum):
    """Host or environment capabilities a manifest entry needs to execute."""

    POSTGRES_CREATEDB = 'postgres-createdb'
    PGBOUNCER = 'pgbouncer'
    DOCKER_TOXIPROXY = 'docker-toxiproxy'
    DOCKER_TIER2 = 'docker-tier2'
    PROFILE_DEFAULT_BOUNDS = 'profile=default-bounds'
    VIRT = 'virt'
    SCALE = 'scale'
    NATIVE_ADDON = 'native-addon'


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    """One runnable proof or tracked gap in ``faults/manifest.toml``."""

    cell: str
    guarantee: str
    client: ClientKind
    runner: RunnerKind
    id: str
    requires: tuple[Requirement, ...]
    kind: CellKind
    cargo_features: tuple[str, ...] = ()
    cargo_target: str | None = None
    cargo_manifest: str | None = None
    note: str = ''
    amber_allowed: bool = False


@dataclass(frozen=True, slots=True)
class Manifest:
    """Validated proof manifest."""

    version: int
    guarantees: tuple[str, ...]
    entries: tuple[ManifestEntry, ...]


@dataclass(frozen=True, slots=True)
class SelectGuarantee:
    guarantees: tuple[str, ...]
    client: ClientKind | None = None


@dataclass(frozen=True, slots=True)
class SelectClient:
    client: ClientKind


@dataclass(frozen=True, slots=True)
class SelectAll:
    pass


type EntrySelector = SelectGuarantee | SelectClient | SelectAll


@dataclass(frozen=True, slots=True)
class EntryResult:
    """Recorded outcome of one manifest entry."""

    cell: str
    guarantee: str
    client: ClientKind
    runner: RunnerKind
    id: str
    kind: CellKind
    verdict: Verdict
    duration_s: float
    detail: str
    missing_requirements: tuple[str, ...] = ()
    doc_limit_ref: str | None = None
    output: str = ''
    """All that the test printed. The report keeps it in a file of its own when the test did not pass."""


@dataclass(frozen=True, slots=True)
class CellRollup:
    cell: str
    guarantee: str
    kind: CellKind
    verdict: Verdict
    entry_count: int
    verdict_counts: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class GuaranteeRollup:
    guarantee: str
    verdict: Verdict
    cell_count: int
    entry_count: int
    verdict_counts: dict[str, int] = field(default_factory=dict)
