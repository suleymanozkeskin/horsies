from dataclasses import dataclass
from enum import Enum


class FraudAdvisoryStatus(Enum):
    CLEAR = "CLEAR"
    FLAGGED_ADVISORY = "FLAGGED_ADVISORY"
    UNAVAILABLE = "UNAVAILABLE"


@dataclass(frozen=True)
class ClaimInput:
    claim_id: str
    policy_number: str
    incident_date_iso: str
    claimed_cents: int


@dataclass(frozen=True)
class PolicyCoverage:
    policy_number: str
    deductible_cents: int
    coverage_limit_cents: int


@dataclass(frozen=True)
class DamageEstimate:
    estimated_cents: int
    adjuster_ref: str


@dataclass(frozen=True)
class FraudAssessment:
    score_pct: int
    flagged: bool
    note: str


@dataclass(frozen=True)
class ClaimDecision:
    claim_id: str
    payout_cents: int
    ledger_entry_id: str
    fraud_status: FraudAdvisoryStatus
    fraud_note: str


@dataclass(frozen=True)
class ClaimApprovedView:
    run_id: str
    decision: ClaimDecision


@dataclass(frozen=True)
class ClaimFailedView:
    run_id: str
    failed_nodes: tuple[str, ...]
    root_cause: str


@dataclass(frozen=True)
class ClaimNotQuarantined:
    """The state of the run was read, and the run is not quarantined."""


@dataclass(frozen=True)
class ClaimQuarantined:
    reason: str


@dataclass(frozen=True)
class ClaimQuarantineNotRead:
    """The state of the run was not read, so nobody knows here whether the run is quarantined."""

    code: str


type ClaimQuarantineView = ClaimNotQuarantined | ClaimQuarantined | ClaimQuarantineNotRead


@dataclass(frozen=True)
class ClaimPendingView:
    run_id: str
    state: str
    quarantine: ClaimQuarantineView


type ClaimOutcomeView = ClaimApprovedView | ClaimFailedView | ClaimPendingView


@dataclass(frozen=True)
class RerunSourceRecorded:
    """The new run records this run as its source."""

    run_id: str


@dataclass(frozen=True)
class RerunSourceNotRecorded:
    """The new run was read, and its origin names no source."""


@dataclass(frozen=True)
class RerunSourceNotRead:
    """The new run was not read, so its recorded source is not known here."""

    code: str


type RerunSourceView = RerunSourceRecorded | RerunSourceNotRecorded | RerunSourceNotRead


@dataclass(frozen=True)
class RerunStartedView:
    new_run_id: str
    source: RerunSourceView
    replayed: bool


@dataclass(frozen=True)
class OperatorActionFailed:
    code: str
    detail: str


type RerunResult = RerunStartedView | OperatorActionFailed


@dataclass(frozen=True)
class CommandDoneView:
    run_id: str
    applied_at_iso: str


@dataclass(frozen=True)
class AlreadyInTargetStateView:
    run_id: str


type OperatorCommandResult = CommandDoneView | AlreadyInTargetStateView | OperatorActionFailed
