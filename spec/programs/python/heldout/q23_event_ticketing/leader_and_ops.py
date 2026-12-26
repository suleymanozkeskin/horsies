from datetime import timedelta

from horsies import (
    AlreadyInTargetState,
    AlreadyRerun,
    AlreadySent,
    AlreadyStarted,
    Applied,
    AsyncAttempt,
    AsyncHorsies,
    AttemptEnded,
    AttemptEndedByHorsies,
    BatchSent,
    BatchStarted,
    BuiltInCode,
    CallName,
    CrashPoint,
    EndedBy,
    Err,
    Found,
    KeyConflict,
    KeyedBatchSent,
    KeyedBatchStarted,
    MaybeApplied,
    MaybeBatchSent,
    MaybeBatchStarted,
    MaybeKeyedBatchSent,
    MaybeKeyedBatchStarted,
    MaybeKeyedRerun,
    MaybeKeyedSent,
    MaybeKeyedSignaled,
    MaybeKeyedStarted,
    MaybeRerun,
    MaybeSent,
    MaybeSignaled,
    MaybeSignaledOrStarted,
    MaybeStarted,
    NotApplied,
    NotRead,
    NotRerun,
    NotSent,
    NotSignaled,
    NotSignaledOrStarted,
    NotStarted,
    Ok,
    Once,
    OutcomeUnknowable,
    RepeatRefusedFirstCallNotCommitted,
    Rerun,
    Sent,
    Signaled,
    SignaledOpenRun,
    Started,
    StartedWithSignal,
    TaskResult,
    TaskRunId,
    TestRuntime,
    WorkflowRunId,
    parse_lost_call,
)

from .clients import InMemorySeatStore, SeatAllocated, SeatStoreUnavailable, StaleLeaderRejected
from .domain import (
    CommandMaybeApplied,
    CommandNotCommittedStartFresh,
    CommandRepairedOk,
    CommandRepeatOutcome,
    CommandRepeatRefused,
    CommandStillUnknown,
    ReleaseBatchInput,
    ReleaseBatchSummary,
    ReleaseLeaderKeyTaken,
    ReleaseLeaderMaybeSent,
    ReleaseLeaderRefused,
    ReleaseLeaderSent,
    ReleaseLeaderStart,
    TicketSaleInput,
    TicketSaleReceipt,
)
from .tasks import (
    DEFINITIONS,
    LeaderError,
    SeatStoreDownError,
    StaleLeaderFencedError,
    TicketBackendDownError,
    TicketSoldOutError,
    fulfill_ticket_sale,
    seat_and_release_leader,
)

# A lost reply of a keyed call or of a command is repaired by the same call again. This bounds the tries.
SAME_CALL_TRIES = 3
LEADER_KEY_KEEP = timedelta(days=7)
SALE_KEY_KEEP = timedelta(days=7)
SALES_QUEUE_NAME = "event_ticket_sales"
MAX_STEPS = 100


async def start_release_leader(
    app: AsyncHorsies,
    batch: ReleaseBatchInput,
) -> ReleaseLeaderStart:
    key = Once(f"release:{batch.event_id}:{batch.release_wave_id}", keep=LEADER_KEY_KEEP)
    for _ in range(SAME_CALL_TRIES):
        match await app.send_keyed(seat_and_release_leader, batch, key=key):
            case Sent(run=ref) | AlreadySent(run=ref):
                return ReleaseLeaderSent(run_id=ref.id.to_text())
            case KeyConflict(run=other):
                return ReleaseLeaderKeyTaken(run_id=other.id.to_text())
            case NotSent(refused):  # a full run limit (one leader runs now) is a NotSent
                return ReleaseLeaderRefused(code=refused.code.value, detail=refused.detail)
            case MaybeKeyedSent():
                continue  # the key makes the same call again safe
    return ReleaseLeaderMaybeSent()


async def pause_sales_queue(
    app: AsyncHorsies,
    *,
    reason: str,
) -> CommandRepeatOutcome:
    """Pauses the sales queue. A command is the key of its own write, so a lost reply is repaired by the same call."""
    # v10 gap: `MaybeApplied` has no `to_text()` and `parse_lost_call` reads only writes with no key, so a lost
    # command cannot be saved as text for later; the program repeats the same call and reports what is still unknown.
    for _ in range(SAME_CALL_TRIES):
        match await app.queues.pause(SALES_QUEUE_NAME, reason=reason):
            case Applied() | AlreadyInTargetState():
                return CommandRepairedOk()
            case NotApplied(refused):
                return CommandRepeatRefused(code=refused.code, detail=refused.detail)
            case MaybeApplied(refused):
                continue
    return CommandMaybeApplied(detail="the reply of the pause was lost on every try")


async def repeat_saved_lost_write(
    app: AsyncHorsies,
    saved_lost_token: str,
) -> CommandRepeatOutcome:
    """Repeats a saved write. The answer is that of the first call if it committed; a write with a key can also answer the
    run of an earlier, equal write, or a conflict with it."""
    match parse_lost_call(saved_lost_token):
        case Ok(lost):
            pass
        case Err(invalid):
            return CommandRepeatRefused(code=invalid.code, detail=invalid.detail)

    match await app.repeat(lost):
        case Sent() | BatchSent() | Started() | BatchStarted() | Signaled() | Rerun():
            return CommandRepairedOk()
        case AlreadySent() | KeyedBatchSent() | AlreadyStarted() | KeyedBatchStarted() | AlreadyRerun():
            return CommandRepairedOk()
        case SignaledOpenRun() | StartedWithSignal():
            return CommandRepairedOk()
        case KeyConflict(run):
            return CommandRepeatRefused(code="KEY_CONFLICT", detail=f"the key names run {run.id.to_text()} of another request")
        case NotSent(RepeatRefusedFirstCallNotCommitted()):
            return _start_fresh()
        case NotStarted(RepeatRefusedFirstCallNotCommitted()):
            return _start_fresh()
        case NotSignaled(RepeatRefusedFirstCallNotCommitted()) | NotRerun(RepeatRefusedFirstCallNotCommitted()):
            return _start_fresh()
        case NotSignaledOrStarted(RepeatRefusedFirstCallNotCommitted()):
            return _start_fresh()
        case MaybeSent(OutcomeUnknowable(run_ids=ids)) | MaybeBatchSent(OutcomeUnknowable(run_ids=ids)):
            return _reconcile_ids(ids)
        case MaybeStarted(OutcomeUnknowable(run_ids=ids)) | MaybeBatchStarted(OutcomeUnknowable(run_ids=ids)):
            return _reconcile_ids(ids)
        case MaybeSignaled(OutcomeUnknowable(run_ids=ids)) | MaybeRerun(OutcomeUnknowable(run_ids=ids)):
            return _reconcile_ids(ids)
        case MaybeSignaledOrStarted(OutcomeUnknowable(run_ids=ids)):
            return _reconcile_ids(ids)
        case (
            MaybeKeyedSent(OutcomeUnknowable(run_ids=ids))
            | MaybeKeyedBatchSent(OutcomeUnknowable(run_ids=ids))
            | MaybeKeyedStarted(OutcomeUnknowable(run_ids=ids))
            | MaybeKeyedBatchStarted(OutcomeUnknowable(run_ids=ids))
            | MaybeKeyedSignaled(OutcomeUnknowable(run_ids=ids))
            | MaybeKeyedRerun(OutcomeUnknowable(run_ids=ids))
        ):
            return _reconcile_ids(ids)
        case (
            MaybeSent() | MaybeBatchSent() | MaybeStarted() | MaybeBatchStarted() | MaybeSignaled() | MaybeRerun()
            | MaybeKeyedSent() | MaybeKeyedBatchSent() | MaybeKeyedStarted() | MaybeKeyedBatchStarted()
            | MaybeKeyedSignaled() | MaybeKeyedRerun() | MaybeSignaledOrStarted()
        ) as still_lost:
            return CommandStillUnknown(lost_token=still_lost.to_text())
        case NotSent(refused) | NotStarted(refused) | NotSignaled(refused) | NotRerun(refused):
            return CommandRepeatRefused(code=refused.code, detail=refused.detail)
        case NotSignaledOrStarted(refused):
            return CommandRepeatRefused(code=refused.code, detail=refused.detail)
        case KeyConflict(existing):
            return CommandRepeatRefused(code="KEY_CONFLICT", detail=f"the run {existing.id.to_text()} holds the key")


def _start_fresh() -> CommandNotCommittedStartFresh:
    return CommandNotCommittedStartFresh(reason="first command never committed; issue a fresh command")


def _reconcile_ids(run_ids: tuple[TaskRunId | WorkflowRunId, ...]) -> CommandRepeatRefused:
    id_text = ", ".join(run_id.to_text() for run_id in run_ids)
    return CommandRepeatRefused(code="OUTCOME_UNKNOWABLE", detail=f"reconcile ids: {id_text}")


async def _open_runtime(test_db_url: str) -> TestRuntime:
    match await TestRuntime.create(DEFINITIONS, url=test_db_url):
        case Ok(rt):
            return rt
        case Err(refused):
            raise AssertionError(f"test runtime not created: {refused.code}: {refused.detail}")


async def _step_once(rt: TestRuntime) -> None:
    match await rt.run_next():
        case Ok():
            return
        case Err(refused):
            raise AssertionError(f"step refused: {refused.code}: {refused.detail}")


async def _lose_worker(rt: TestRuntime) -> None:
    match await rt.lose_worker():
        case Ok():
            return
        case Err(refused):
            raise AssertionError(f"lose_worker refused: {refused.code}: {refused.detail}")


async def _run_idle(rt: TestRuntime) -> None:
    match await rt.run_until_idle(max_items=MAX_STEPS):
        case Ok():
            return
        case Err(refused):
            raise AssertionError(f"run_until_idle refused: {refused.code}: {refused.detail}")


async def test_lost_reply_and_leader_fencing_recovery(test_db_url: str) -> None:
    rt = await _open_runtime(test_db_url)
    seat_store = InMemorySeatStore()

    async def fake_sale(
        attempt: AsyncAttempt, sale: TicketSaleInput
    ) -> TaskResult[TicketSaleReceipt, TicketBackendDownError | TicketSoldOutError]:
        return Ok(TicketSaleReceipt(sale_id=sale.sale_id, confirmation_code=attempt.operation_key))

    async def fake_leader(
        attempt: AsyncAttempt, batch: ReleaseBatchInput
    ) -> TaskResult[ReleaseBatchSummary, LeaderError]:
        for seat_code in batch.seat_codes:
            wrote = seat_store.write_seat(
                event_id=batch.event_id,
                release_wave_id=batch.release_wave_id,
                seat_code=seat_code,
                fencing_token=attempt.fencing_token,
            )
            match wrote:
                case SeatAllocated():
                    pass
                case StaleLeaderRejected(sent_token=s_tok, current_leader_token=c_tok):
                    return Err(StaleLeaderFencedError(sent_token=s_tok, current_leader_token=c_tok))
                case SeatStoreUnavailable(detail=detail):
                    return Err(SeatStoreDownError(detail=detail))
        return Ok(
            ReleaseBatchSummary(
                event_id=batch.event_id,
                release_wave_id=batch.release_wave_id,
                seats_written=len(batch.seat_codes),
                email_batch_id=attempt.operation_key,
            )
        )

    async with rt:
        rt.with_body(fulfill_ticket_sale, fake_sale)
        rt.with_body(seat_and_release_leader, fake_leader)

        # 1. A lost reply on a keyed send is repaired inside the call, so the sale is sent once. The same call
        # again names the same run.
        rt.lose_next_reply(CallName.SEND)
        sale = TicketSaleInput(
            event_id="evt-1",
            sale_id="sale-1",
            buyer_email="fan@example.com",
            seat_section="A",
            quantity=2,
        )
        sale_key = Once("sale:sale-1", keep=SALE_KEY_KEEP)
        match await rt.app.send_keyed(fulfill_ticket_sale, sale, key=sale_key):
            case Sent(run=first_run):
                pass
            case other:
                raise AssertionError(f"expected the repaired send, got {other}")
        match await rt.app.send_keyed(fulfill_ticket_sale, sale, key=sale_key):
            case AlreadySent(run=second_run):
                assert second_run.id.to_text() == first_run.id.to_text()
            case other:
                raise AssertionError(f"expected the same run for the same key, got {other}")

        # 2. A worker crash mid-leader triggers recovery and a strictly higher fencing token.
        batch = ReleaseBatchInput(event_id="evt-1", release_wave_id="w1", seat_codes=("A1", "A2"))
        match await rt.app.send(seat_and_release_leader, batch):
            case Sent(run=leader_ref):
                pass
            case other:
                raise AssertionError(f"leader send failed: {other}")

        rt.crash_at(CrashPoint.AFTER_BEGIN_COMMIT)
        await _step_once(rt)
        await _lose_worker(rt)
        await _run_idle(rt)

        match await rt.app.attempts(leader_ref):
            case Found(attempts):
                assert len(attempts) >= 2
                match attempts[0]:
                    case AttemptEnded(end=AttemptEndedByHorsies(code=code, ended_by=ended_by)):
                        assert code is BuiltInCode.ATTEMPT_LOST_WITH_WORKER
                        assert ended_by is EndedBy.RECOVERY
                    case first_end:
                        raise AssertionError(f"expected recovery end, got {first_end}")
            case NotRead(refused):
                raise AssertionError(f"attempts lookup failed: {refused.code}")

        assert len(seat_store.accepted_tokens) >= 1
        stale_write = seat_store.write_seat(
            event_id=batch.event_id,
            release_wave_id=batch.release_wave_id,
            seat_code="A1",
            fencing_token=seat_store.accepted_tokens[-1] - 1,
        )
        match stale_write:
            case StaleLeaderRejected():
                pass
            case other:
                raise AssertionError(f"expected stale leader rejection, got {other}")
