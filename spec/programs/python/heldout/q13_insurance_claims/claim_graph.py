from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    Cancelled,
    Completed,
    DeadlinePassed,
    Definitions,
    Err,
    Execution,
    FailedOutcomeReturned,
    GraphBuilder,
    GraphEnd,
    NodeNotEnded,
    NodeSkipped,
    NotCompleted,
    Ok,
    PROCESS_LOSS_CODES,
    Queue,
    Retention,
    Retry,
    BuiltInFailure,
    TaskResult,
)
from perennial.sets import NodeOutcome

from .clients import (
    ApprovalLedgerUnavailable,
    ApprovalRecorded,
    EstimateReady,
    EstimateServiceUnavailable,
    FraudScored,
    FraudServiceUnavailable,
    PolicyActive,
    PolicyInactive,
    get_claims_gateway,
)
from .domain import (
    ClaimDecision,
    ClaimInput,
    DamageEstimate,
    FraudAdvisoryStatus,
    FraudAssessment,
    PolicyCoverage,
)

CLAIMS_QUEUE = Queue("insurance_claims", priority=40)
CLAIMS_CANCEL_GRACE = timedelta(seconds=20)


class PolicyInactiveError(perennial.Error, code="POLICY_INACTIVE"):
    policy_number: str
    reason: str


class EstimateServiceDownError(perennial.Error, code="ESTIMATE_SERVICE_DOWN"):
    detail: str


class FraudServiceDownError(perennial.Error, code="FRAUD_SERVICE_DOWN"):
    detail: str


class ApprovalLedgerDownError(perennial.Error, code="APPROVAL_LEDGER_DOWN"):
    detail: str


@dataclass(frozen=True)
class ApprovalInput:
    claim_id: str
    policy: PolicyCoverage
    estimate: DamageEstimate
    fraud_outcome: NodeOutcome[FraudAssessment, FraudServiceDownError]


PROCESS_ONLY_RETRY = Retry.exponential(
    max_attempts=3,
    base=timedelta(seconds=5),
    max_delay=timedelta(seconds=30),
    jitter_pct=15,
    on=PROCESS_LOSS_CODES,
)

ESTIMATE_RETRY = Retry.exponential(
    max_attempts=4,
    base=timedelta(seconds=10),
    max_delay=timedelta(minutes=2),
    jitter_pct=20,
    on=(EstimateServiceDownError, *PROCESS_LOSS_CODES),
)

LEDGER_RETRY = Retry.exponential(
    max_attempts=5,
    base=timedelta(seconds=5),
    max_delay=timedelta(minutes=1),
    jitter_pct=15,
    on=(ApprovalLedgerDownError, *PROCESS_LOSS_CODES),
)


@perennial.task(
    "check_policy",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=CLAIMS_QUEUE,
    cancel_grace=CLAIMS_CANCEL_GRACE,
    retry=PROCESS_ONLY_RETRY,
    retention=Retention.days(365),
)
async def check_policy(
    attempt: AsyncAttempt,
    claim: ClaimInput,
) -> TaskResult[PolicyCoverage, PolicyInactiveError]:
    res = await get_claims_gateway().verify_policy(
        policy_number=claim.policy_number,
        incident_date_iso=claim.incident_date_iso,
    )
    match res:
        case PolicyActive(deductible_cents=ded, coverage_limit_cents=limit):
            return Ok(
                PolicyCoverage(
                    policy_number=claim.policy_number,
                    deductible_cents=ded,
                    coverage_limit_cents=limit,
                )
            )
        case PolicyInactive(reason=reason):
            return Err(PolicyInactiveError(policy_number=claim.policy_number, reason=reason))


@perennial.task(
    "estimate_damage",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=45),
    queue=CLAIMS_QUEUE,
    cancel_grace=CLAIMS_CANCEL_GRACE,
    retry=ESTIMATE_RETRY,
    retention=Retention.days(365),
)
async def estimate_damage(
    attempt: AsyncAttempt,
    claim: ClaimInput,
) -> TaskResult[DamageEstimate, EstimateServiceDownError]:
    res = await get_claims_gateway().estimate_damage(
        claim_id=claim.claim_id,
        claimed_cents=claim.claimed_cents,
    )
    match res:
        case EstimateReady(estimated_cents=cents, adjuster_ref=ref):
            return Ok(DamageEstimate(estimated_cents=cents, adjuster_ref=ref))
        case EstimateServiceUnavailable(detail=detail):
            return Err(EstimateServiceDownError(detail=detail))


@perennial.task(
    "check_fraud",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=CLAIMS_QUEUE,
    cancel_grace=CLAIMS_CANCEL_GRACE,
    retention=Retention.days(365),
)
async def check_fraud(
    attempt: AsyncAttempt,
    claim: ClaimInput,
) -> TaskResult[FraudAssessment, FraudServiceDownError]:
    res = await get_claims_gateway().score_fraud(
        claim_id=claim.claim_id,
        policy_number=claim.policy_number,
    )
    match res:
        case FraudScored(score_pct=score, flagged=flagged, note=note):
            return Ok(FraudAssessment(score_pct=score, flagged=flagged, note=note))
        case FraudServiceUnavailable(detail=detail):
            return Err(FraudServiceDownError(detail=detail))


@perennial.task(
    "approve_claim",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=CLAIMS_QUEUE,
    cancel_grace=CLAIMS_CANCEL_GRACE,
    retry=LEDGER_RETRY,
    retention=Retention.days(365),
)
async def approve_claim(
    attempt: AsyncAttempt,
    inp: ApprovalInput,
) -> TaskResult[ClaimDecision, ApprovalLedgerDownError]:
    # The fraud node is advisory: every outcome of it is an input here, and none stops the approval.
    match inp.fraud_outcome:
        case Completed(assessment):
            fraud_status = (
                FraudAdvisoryStatus.FLAGGED_ADVISORY
                if assessment.flagged
                else FraudAdvisoryStatus.CLEAR
            )
            fraud_note = f"score={assessment.score_pct}% ({assessment.note})"
        case FraudServiceDownError(detail=detail):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory fraud check failed: {detail}"
        case NotCompleted(BuiltInFailure(code=code, detail=detail)):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory fraud system failure ({code.value}): {detail}"
        case NotCompleted(Cancelled(code=cause)):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory fraud cancelled: {cause.value}"
        case NotCompleted(DeadlinePassed(code=cause)):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory fraud expired: {cause.value}"
        case NotCompleted(FailedOutcomeReturned(code=code)):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory fraud returned a failed outcome ({code.value})"
        case NotCompleted(NodeSkipped(node=node_id)):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory node skipped: {node_id}"
        case NodeNotEnded(node=node_id):
            fraud_status = FraudAdvisoryStatus.UNAVAILABLE
            fraud_note = f"advisory node had not ended: {node_id}"

    gross = max(0, inp.estimate.estimated_cents - inp.policy.deductible_cents)
    payout_cents = min(gross, inp.policy.coverage_limit_cents)
    written = await get_claims_gateway().record_approval(
        claim_id=inp.claim_id,
        payout_cents=payout_cents,
        fraud_note=fraud_note,
        idempotency_key=attempt.operation_key,
    )
    match written:
        case ApprovalRecorded(ledger_entry_id=entry_id):
            return Ok(
                ClaimDecision(
                    claim_id=inp.claim_id,
                    payout_cents=payout_cents,
                    ledger_entry_id=entry_id,
                    fraud_status=fraud_status,
                    fraud_note=fraud_note,
                )
            )
        case ApprovalLedgerUnavailable(detail=detail):
            return Err(ApprovalLedgerDownError(detail=detail))


SAMPLE_CLAIM = ClaimInput(
    claim_id="CLM-CHECK-001",
    policy_number="POL-001",
    incident_date_iso="2026-01-15",
    claimed_cents=250_000,
)


@perennial.graph(
    "process_insurance_claim",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=2)),
    queue=CLAIMS_QUEUE,
    retention=Retention.days(365),
    check_inputs=(SAMPLE_CLAIM,),
)
def process_insurance_claim(
    g: GraphBuilder,
    claim: ClaimInput,
) -> GraphEnd[ClaimDecision]:
    policy = g.task("check_policy", check_policy, claim)
    estimate = g.task("estimate_damage", estimate_damage, claim)
    fraud = g.task("check_fraud", check_fraud, claim)
    approve = g.task(
        "approve_claim",
        approve_claim,
        ApprovalInput(
            claim_id=claim.claim_id,
            policy=policy.value(),
            estimate=estimate.value(),
            fraud_outcome=fraud.outcome(),
        ),
        waits_for=AllOf(policy, estimate, fraud.ended()),
    )
    return g.end(output=approve, completes_when=AllOf(policy, estimate, approve))


DEFINITIONS = Definitions(
    tasks=(check_policy, estimate_damage, check_fraud, approve_claim),
    workflows=(process_insurance_claim,),
)
