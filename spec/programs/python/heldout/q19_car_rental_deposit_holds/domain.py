from dataclasses import dataclass
from enum import Enum


class RentalHoldStatus(Enum):
    HOLD_RELEASED = "HOLD_RELEASED"
    FULL_VALUE_CHARGED = "FULL_VALUE_CHARGED"


@dataclass(frozen=True)
class RentalHoldInput:
    rental_id: str
    customer_id: str
    card_token: str
    deposit_cents: int
    late_fee_cents: int
    full_value_cents: int


@dataclass(frozen=True)
class HoldPlaceRequest:
    rental_id: str
    card_token: str
    deposit_cents: int
    reference_id: str


@dataclass(frozen=True)
class HoldReceipt:
    hold_id: str


@dataclass(frozen=True)
class HoldReleaseRequest:
    rental_id: str
    hold_id: str
    station: str


@dataclass(frozen=True)
class HoldChargeRequest:
    rental_id: str
    hold_id: str
    amount_cents: int
    recorded_at_iso: str


@dataclass(frozen=True)
class ChargeReceipt:
    charge_id: str
    amount_cents: int


@dataclass(frozen=True)
class RentalHoldOutcome:
    rental_id: str
    status: RentalHoldStatus
    opened_at_iso: str
    late_fee_charge_id: str | None
    final_reference: str


@dataclass(frozen=True)
class BrokenReplayGroupView:
    workflow_name: str
    workflow_version: int
    first_difference: str
    affected_runs: int
    sample_run_ids: tuple[str, ...]


@dataclass(frozen=True)
class DeployGateReport:
    safe_to_deploy: bool
    clock_violations: tuple[str, ...]
    other_check_problems: tuple[str, ...]
    replay_tested: int
    replay_not_tested: int
    broken_groups: tuple[BrokenReplayGroupView, ...]
