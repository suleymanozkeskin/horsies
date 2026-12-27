from datetime import timedelta

from perennial import (
    AnyWorkflowRunRef,
    AsyncPerennial,
    Err,
    FeedEmpty,
    FeedGap,
    FeedPosition,
    FeedPositionAheadOfReader,
    FeedReaderNotRegistered,
    FeedStart,
    FeedWindow,
    MaybeAcknowledged,
    MaybeReaderRegistered,
    NotRead,
    ReaderNotRegistered,
    Ok,
    ReaderAlreadyRegistered,
    ReaderRegistered,
    WorkflowRunQuarantinedEvent,
)

from .clients import CheckpointStore, TicketingClient
from .domain import FeedGapAlert, KnownFixRule, TriageDecision, TriageOutcomeKind
from .quarantine_handler import handle_quarantined_run

READER_NAME = "banking_fraud_alert_triage"
READER_MAX_LAG = timedelta(days=7)
# A register whose reply was lost is repaired by the same call again. This bounds the tries.
REGISTER_TRIES = 2


async def register_or_resume_reader(
    app: AsyncPerennial,
    checkpoints: CheckpointStore,
) -> FeedPosition | None:
    saved_text = await checkpoints.load_position()
    start: FeedStart | FeedPosition = FeedStart.OLDEST
    saved_pos: FeedPosition | None = None
    if saved_text is not None:
        match FeedPosition.parse(saved_text):
            case Ok(pos):
                start = pos
                saved_pos = pos
            case Err():
                start = FeedStart.OLDEST

    for _ in range(REGISTER_TRIES):
        match await app.feed.register(READER_NAME, start=start, max_lag=READER_MAX_LAG):
            case ReaderRegistered(position=reg_pos) | ReaderAlreadyRegistered(position=reg_pos):
                # The saved checkpoint of the service wins over the position of an existing reader.
                cursor = saved_pos if saved_pos is not None else reg_pos
                await checkpoints.save_position(cursor.to_text())
                return cursor
            case MaybeReaderRegistered():
                continue
            case ReaderNotRegistered():
                return None
    return None


async def poll_feed_once(
    app: AsyncPerennial,
    checkpoints: CheckpointStore,
    tickets: TicketingClient,
    *,
    cursor: FeedPosition,
    known_fixes: tuple[KnownFixRule, ...],
    escalation_ref: AnyWorkflowRunRef | None,
    max_wait: timedelta,
) -> tuple[FeedPosition, list[TriageDecision]]:
    decisions: list[TriageDecision] = []
    match await app.feed.acknowledge_and_read(READER_NAME, acknowledge_to=cursor, max_wait=max_wait):
        case FeedWindow(events=events, last_position=last_pos):
            for entry in events:
                match entry.event:
                    case WorkflowRunQuarantinedEvent() as q_event:
                        decision = await handle_quarantined_run(
                            app,
                            tickets,
                            event=q_event,
                            known_fixes=known_fixes,
                            escalation_ref=escalation_ref,
                        )
                        decisions.append(decision)
                        if decision.kind is TriageOutcomeKind.DEFERRED_RETRY:
                            return (cursor, decisions)
                    case _:
                        pass
            await checkpoints.save_position(last_pos.to_text())
            return (last_pos, decisions)
        case FeedEmpty(position=pos):
            return (pos, decisions)
        case NotRead(FeedGap(lowest_position=lowest)):
            _ = await tickets.open_gap_alert(
                FeedGapAlert(
                    dedup_key=f"feed-gap:{lowest.to_text()}",
                    lowest_position=lowest.to_text(),
                    note="events dropped by retention while triage service was offline",
                )
            )
            await checkpoints.save_position(lowest.to_text())
            return (lowest, decisions)
        case NotRead(FeedReaderNotRegistered()):
            resumed = await register_or_resume_reader(app, checkpoints)
            return (resumed if resumed is not None else cursor, decisions)
        case NotRead(FeedPositionAheadOfReader()) | NotRead() | MaybeAcknowledged():
            # MaybeAcknowledged: the same call again is safe, so the next poll reads from the same cursor.
            return (cursor, decisions)
