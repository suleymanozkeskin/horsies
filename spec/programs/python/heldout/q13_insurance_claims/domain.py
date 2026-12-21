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
class ClaimPendingView:
    run_id: str
    state: str
    quarantine_reason: str | None


type ClaimOutcomeView = ClaimApprovedView | ClaimFailedView | ClaimPendingView


@dataclass(frozen=True)
class RerunStartedView:
    new_run_id: str
    source_run_id: str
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
