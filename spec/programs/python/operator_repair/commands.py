"""Operator repair commands (unblock and move_to_version) with one-shot lost-reply repair."""

from perennial import (
    AlreadyInTargetState,
    Applied,
    AsyncPerennial,
    CommandNotAllowedInState,
    DurableRunRef,
    MaybeApplied,
    NotApplied,
    NotQuarantined,
    QuarantineId,
    QuarantineNotCurrent,
    RunAlreadyEnded,
    RunOfAnotherDefinition,
    VersionMoveChangesRunLimit,
    VersionMoveDropsBufferedSignal,
    VersionMoveRecorded,
    EncodedValue,
    EncodedError,
    EncodedWorkflowRunRef,
)
from perennial.sets import VersionMoveOutcome, UnblockOutcome

from .domain import RepairAction, RunRepairReport

UNBLOCK_REASON = "workflow code fix deployed; unblocking quarantined run"
MOVE_TO_V2_REASON = "step input changed; moving run to workflow version 2"
TARGET_VERSION = 2


def report_of_unblock(run_text: str, outcome: UnblockOutcome) -> RunRepairReport:
    match outcome:
        case Applied(applied_at):
            return RunRepairReport(run_text, RepairAction.UNBLOCKED, f"unblocked at {applied_at.isoformat()}")
        case AlreadyInTargetState():
            return RunRepairReport(run_text, RepairAction.SKIPPED, "already in the unblocked state")
        case NotApplied(RunAlreadyEnded(end=end)):
            return RunRepairReport(run_text, RepairAction.SKIPPED, f"already ended ({end})")
        case NotApplied(NotQuarantined()):
            return RunRepairReport(run_text, RepairAction.SKIPPED, "no longer quarantined")
        case NotApplied(QuarantineNotCurrent()):
            return RunRepairReport(run_text, RepairAction.SKIPPED, "quarantine id is no longer current")
        case NotApplied(CommandNotAllowedInState(state=state)):
            return RunRepairReport(run_text, RepairAction.SKIPPED, f"unblock not allowed in state {state}")
        case NotApplied(RunOfAnotherDefinition()):
            return RunRepairReport(run_text, RepairAction.SKIPPED, "not a durable-function run")
        case NotApplied(reason):
            return RunRepairReport(
                run_text, RepairAction.FAILED, f"unblock refused ({reason.code}, retry {reason.retry}): {reason.detail}"
            )
        case MaybeApplied(reason):
            return RunRepairReport(
                run_text, RepairAction.FAILED, f"unblock reply lost again ({reason.code}): the unblock may be applied"
            )


def report_of_move(run_text: str, outcome: VersionMoveOutcome) -> RunRepairReport:
    match outcome:
        case VersionMoveRecorded(version):
            return RunRepairReport(run_text, RepairAction.MOVED_TO_V2, f"moved to version {version}")
        case NotApplied(RunAlreadyEnded(end=end)):
            return RunRepairReport(run_text, RepairAction.SKIPPED, f"already ended ({end})")
        case NotApplied(CommandNotAllowedInState(state=state)):
            return RunRepairReport(run_text, RepairAction.SKIPPED, f"move not allowed in state {state}")
        case NotApplied(RunOfAnotherDefinition()):
            return RunRepairReport(run_text, RepairAction.SKIPPED, "not a durable-function run")
        case NotApplied(VersionMoveChangesRunLimit()):
            return RunRepairReport(run_text, RepairAction.FAILED, "version 2 changes the run limit")
        case NotApplied(VersionMoveDropsBufferedSignal(signal=signal_name)):
            return RunRepairReport(run_text, RepairAction.FAILED, f"version 2 drops buffered signal {signal_name}")
        case NotApplied(reason):
            return RunRepairReport(
                run_text, RepairAction.FAILED, f"move refused ({reason.code}, retry {reason.retry}): {reason.detail}"
            )
        case MaybeApplied(reason):
            return RunRepairReport(
                run_text, RepairAction.FAILED, f"move reply lost again ({reason.code}): the move may be recorded"
            )


async def unblock_run(app: AsyncPerennial, ref: EncodedWorkflowRunRef, quarantine_id: QuarantineId) -> RunRepairReport:
    """Unblocks one run of either form. A lost reply is repaired once: a command is its own key, so the same call
    again is safe."""
    run_id = ref.id
    first = await app.unblock(ref, quarantine=quarantine_id, reason=UNBLOCK_REASON)
    match first:
        case MaybeApplied():
            repair = await app.unblock(ref, quarantine=quarantine_id, reason=UNBLOCK_REASON)
            return report_of_unblock(run_id.to_text(), repair)
        case _:
            return report_of_unblock(run_id.to_text(), first)


async def move_run_to_v2(
    app: AsyncPerennial, ref: DurableRunRef[EncodedValue, EncodedValue, EncodedError]
) -> RunRepairReport:
    """Moves one durable-function run to version 2. A lost reply is repaired once: the same call again is safe."""
    run_id = ref.id
    first = await app.move_to_version(ref, version=TARGET_VERSION, reason=MOVE_TO_V2_REASON)
    match first:
        case MaybeApplied():
            repair = await app.move_to_version(ref, version=TARGET_VERSION, reason=MOVE_TO_V2_REASON)
            return report_of_move(run_id.to_text(), repair)
        case _:
            return report_of_move(run_id.to_text(), first)
