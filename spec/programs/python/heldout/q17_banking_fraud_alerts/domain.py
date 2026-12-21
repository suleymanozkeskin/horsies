from dataclasses import dataclass
from enum import Enum


class TriageOutcomeKind(Enum):
    UNBLOCKED = "UNBLOCKED"
    ALREADY_RESOLVED = "ALREADY_RESOLVED"
    TICKET_OPENED = "TICKET_OPENED"
    DEFERRED_RETRY = "DEFERRED_RETRY"


@dataclass(frozen=True)
class KnownFixRule:
    workflow_name: str
    reason_code: str
    detail_contains: str
    fix_ticket_id: str


@dataclass(frozen=True)
class QuarantineTicket:
    dedup_key: str
    run_id: str
    workflow_name: str | None
    quarantine_id: str
    reason_code: str
    detail: str
    since_iso: str


@dataclass(frozen=True)
class FeedGapAlert:
    dedup_key: str
    lowest_position: str
    note: str


@dataclass(frozen=True)
class TriageDecision:
    kind: TriageOutcomeKind
    run_id: str
    note: str


def match_known_fix(
    rules: tuple[KnownFixRule, ...],
    *,
    workflow_name: str | None,
    reason_code: str,
    detail: str,
) -> KnownFixRule | None:
    if workflow_name is None:
        return None
    for rule in rules:
        if (
            rule.workflow_name == workflow_name
            and rule.reason_code == reason_code
            and rule.detail_contains in detail
        ):
            return rule
    return None
