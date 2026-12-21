from dataclasses import dataclass


@dataclass(frozen=True)
class ReadableValue:
    text: str
    size_bytes: int


@dataclass(frozen=True)
class UnreadableValue:
    reason: str


type StoredValueView = ReadableValue | UnreadableValue


@dataclass(frozen=True)
class QuarantineSummary:
    quarantine_id: str
    reason: str
    what_to_fix: str
    since_iso: str


@dataclass(frozen=True)
class FailedStepReport:
    step_number: int
    node_id: str | None
    step_kind: str
    task_run_id: str | None
    task_name: str | None
    worker_id: str | None
    error_code: str
    error_detail: str
    error_readable: bool


@dataclass(frozen=True)
class TicketRunDiagnosis:
    run_id: str
    workflow_name: str | None
    workflow_version: int
    state: str
    outcome_summary: str
    input_view: StoredValueView
    quarantine: QuarantineSummary | None
    failed_steps: tuple[FailedStepReport, ...]


@dataclass(frozen=True)
class InspectionRefusal:
    run_id: str
    code: str
    detail: str


type DiagnosisResult = TicketRunDiagnosis | InspectionRefusal


@dataclass(frozen=True)
class LogRecordLink:
    log_id: str
    workflow_run_id: str | None
    step_number: int | None
    task_run_id: str | None
    note: str
