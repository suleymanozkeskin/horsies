from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class PolicyActive:
    deductible_cents: int
    coverage_limit_cents: int


@dataclass(frozen=True)
class PolicyInactive:
    reason: str


type PolicyLookupResult = PolicyActive | PolicyInactive


@dataclass(frozen=True)
class EstimateReady:
    estimated_cents: int
    adjuster_ref: str


@dataclass(frozen=True)
class EstimateServiceUnavailable:
    detail: str


type EstimateLookupResult = EstimateReady | EstimateServiceUnavailable


@dataclass(frozen=True)
class FraudScored:
    score_pct: int
    flagged: bool
    note: str


@dataclass(frozen=True)
class FraudServiceUnavailable:
    detail: str


type FraudLookupResult = FraudScored | FraudServiceUnavailable


@dataclass(frozen=True)
class ApprovalRecorded:
    ledger_entry_id: str


@dataclass(frozen=True)
class ApprovalLedgerUnavailable:
    detail: str


type ApprovalWriteResult = ApprovalRecorded | ApprovalLedgerUnavailable


class ClaimsGateway(Protocol):
    async def verify_policy(self, *, policy_number: str, incident_date_iso: str) -> PolicyLookupResult: ...

    async def estimate_damage(self, *, claim_id: str, claimed_cents: int) -> EstimateLookupResult: ...

    async def score_fraud(self, *, claim_id: str, policy_number: str) -> FraudLookupResult: ...

    async def record_approval(
        self,
        *,
        claim_id: str,
        payout_cents: int,
        fraud_note: str,
        idempotency_key: str,
    ) -> ApprovalWriteResult: ...


_gateway: ClaimsGateway | None = None


def configure_claims_gateway(gateway: ClaimsGateway) -> None:
    global _gateway
    _gateway = gateway


def get_claims_gateway() -> ClaimsGateway:
    if _gateway is None:
        raise RuntimeError("claims gateway not configured")
    return _gateway
