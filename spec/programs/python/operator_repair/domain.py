"""Plain domain records for operator_repair. No Perennial name."""

from dataclasses import dataclass
from enum import Enum


class RepairAction(Enum):
    UNBLOCKED = "UNBLOCKED"
    MOVED_TO_V2 = "MOVED_TO_V2"
    LEFT_ALONE = "LEFT_ALONE"
    SKIPPED = "SKIPPED"
    FAILED = "FAILED"


@dataclass(frozen=True)
class RunRepairReport:
    run_id: str
    action: RepairAction
    detail: str
