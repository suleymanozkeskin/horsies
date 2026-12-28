from datetime import timedelta

from perennial import (
    AlreadySent,
    AsyncPerennial,
    ChangeToken,
    Completed,
    Err,
    KeyConflict,
    MaybeKeyedSent,
    NoMoreValues,
    NoNewValueYet,
    NoOutputYet,
    NotCompleted,
    NotRead,
    NotSent,
    Ok,
    Once,
    OutputCut,
    OutputDone,
    OutputPosition,
    OutputRead,
    Seen,
    Sent,
    StillOpen,
    TaskRunId,
    ValueErased,
)

from .domain import (
    FinalOcrOutcome,
    NoNewPageYet,
    OcrJobFinished,
    OcrPollRefused,
    PagesBatch,
    PageStreamUpdate,
    ProgressSnapshot,
    ProgressUnchanged,
    ProgressUpdate,
    ScanDocumentInput,
    decode_page_chunk,
)
from .tasks import (
    OCR_PROGRESS,
    OcrTemporaryError,
    PageCorruptedError,
    ocr_scanned_document,
)

# A lost reply of a keyed send is repaired by the same call again. The call is made at most this many times.
MAX_SEND_CALLS = 2


async def submit_document_ocr(app: AsyncPerennial, doc: ScanDocumentInput) -> str | OcrPollRefused:
    key = Once(f"ocr:{doc.document_id}", keep=timedelta(days=7))
    for _ in range(MAX_SEND_CALLS):
        match await app.send_keyed(ocr_scanned_document, doc, key=key):
            case Sent(run=ref) | AlreadySent(run=ref):
                return ref.id.to_text()
            case KeyConflict(run=existing):
                # A key held by a run of another request is a refusal. `KeyConflict` has no
                # code, so the answer names its own code.
                return OcrPollRefused(
                    code="KEY_CONFLICT",
                    detail=f"run {existing.id.to_text()} holds this document key with another input",
                )
            case NotSent(reason):
                return OcrPollRefused(code=reason.code.value, detail=reason.detail)
            case MaybeKeyedSent():
                continue  # the key makes the same call again safe
    return OcrPollRefused(code="LOST_REPLY", detail="the reply of the send was lost twice; try again later")


async def read_pages_since(
    app: AsyncPerennial,
    run_id_text: str,
    *,
    after: OutputPosition | None,
    max_wait: timedelta,
) -> PageStreamUpdate:
    match TaskRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(error):
            return OcrPollRefused(code=error.code.value, detail=error.detail)

    ref = ocr_scanned_document.ref(run_id)
    match await app.wait_output(ref, after=after, max_wait=max_wait):
        case OutputRead(attempt=attempt, chunks=chunks):
            pages = tuple(decode_page_chunk(c.number, c.data) for c in chunks)
            next_cursor = (
                OutputPosition(attempt, chunks[-1].number) if chunks else (after or OutputPosition(attempt, 0))
            )
            return PagesBatch(
                pages=pages,
                next_cursor=next_cursor,
                truncated_at_limit=False,
            )
        case OutputCut(position=position):
            return PagesBatch(pages=(), next_cursor=position, truncated_at_limit=True)
        case NoOutputYet(state=state):
            return NoNewPageYet(state=state.value)
        case OutputDone(end=end_kind):
            return OcrJobFinished(end_kind=end_kind.value)
        case NotRead(ValueErased()):
            return OcrPollRefused(code="VALUE_ERASED", detail="live output erased")
        case NotRead(reason):
            return OcrPollRefused(code=reason.code.value, detail=reason.detail)


async def follow_ocr_progress(
    app: AsyncPerennial,
    run_id_text: str,
    *,
    after_token_text: str | None,
    max_wait: timedelta,
) -> ProgressUpdate:
    match TaskRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(error):
            return OcrPollRefused(code=error.code.value, detail=error.detail)

    token: ChangeToken | None = None
    if after_token_text is not None:
        match ChangeToken.parse(after_token_text):
            case Ok(parsed_token):
                token = parsed_token
            case Err(error):
                return OcrPollRefused(code=error.code.value, detail=error.detail)

    ref = ocr_scanned_document.ref(run_id)
    match await app.wait_published(ref, OCR_PROGRESS, after=token, max_wait=max_wait):
        case Seen(value=progress, token=seen_token, skipped=skipped):
            return ProgressSnapshot(progress=progress, token_text=seen_token.to_text(), skipped=skipped)
        case NoNewValueYet(state=state):
            return ProgressUnchanged(state=state.value)
        case NoMoreValues(end=end_kind):
            return OcrJobFinished(end_kind=end_kind.value)
        case NotRead(ValueErased()):
            return OcrPollRefused(code="VALUE_ERASED", detail="progress erased")
        case NotRead(reason):
            return OcrPollRefused(code=reason.code.value, detail=reason.detail)


async def wait_for_ocr_completion(
    app: AsyncPerennial,
    run_id_text: str,
    *,
    max_wait: timedelta,
) -> FinalOcrOutcome:
    match TaskRunId.parse(run_id_text):
        case Ok(run_id):
            pass
        case Err(error):
            return FinalOcrOutcome(summary=None, status=error.code.value, detail=error.detail)

    ref = ocr_scanned_document.ref(run_id)
    match await app.wait(ref, max_wait=max_wait):
        case Completed(summary):
            return FinalOcrOutcome(summary=summary, status="COMPLETED", detail=summary.archive_id)
        case PageCorruptedError(page_number=page_no, reason=reason):
            return FinalOcrOutcome(
                summary=None,
                status="PAGE_CORRUPTED",
                detail=f"page {page_no}: {reason}",
            )
        case OcrTemporaryError(detail=detail):
            return FinalOcrOutcome(summary=None, status="OCR_TEMPORARY_ERROR", detail=detail)
        case NotCompleted(reason):
            return FinalOcrOutcome(summary=None, status=reason.code.value, detail=reason.detail or reason.code.value)
        case StillOpen(state=state):
            return FinalOcrOutcome(summary=None, status="TIMED_OUT", detail=state.value)
        case NotRead(ValueErased()):
            return FinalOcrOutcome(summary=None, status="VALUE_ERASED", detail="result erased")
        case NotRead(reason):
            return FinalOcrOutcome(summary=None, status=reason.code.value, detail=reason.detail)
