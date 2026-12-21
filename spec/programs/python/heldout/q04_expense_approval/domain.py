from dataclasses import dataclass
from enum import Enum


class DecisionKind(Enum):
    APPROVE = "APPROVE"
    REJECT = "REJECT"


class ExpenseStatus(Enum):
    PAID = "PAID"
    REJECTED = "REJECTED"
    NO_ANSWER = "NO_ANSWER"


@dataclass(frozen=True)
class ExpenseSubmission:
    expense_id: str
    employee_id: str
    manager_id: str
    amount_cents: int
    currency: str
    description: str


@dataclass(frozen=True)
class PayoutRequest:
    expense_id: str
    employee_id: str
    amount_cents: int
    currency: str


@dataclass(frozen=True)
class PayoutReceipt:
    transfer_id: str


@dataclass(frozen=True)
class EmployeeNotice:
    expense_id: str
    employee_id: str
    message: str


@dataclass(frozen=True)
class ExpenseOutcome:
    expense_id: str
    status: ExpenseStatus
    detail: str


@dataclass(frozen=True)
class SubmitAccepted:
    run_id: str
    replayed: bool


@dataclass(frozen=True)
class SubmitRefused:
    reason: str


type SubmitResult = SubmitAccepted | SubmitRefused


@dataclass(frozen=True)
class DecisionRecorded:
    run_id: str
    already_recorded: bool


@dataclass(frozen=True)
class DecisionRefused:
    reason: str


type DecisionResult = DecisionRecorded | DecisionRefused
