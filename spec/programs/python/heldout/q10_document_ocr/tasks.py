from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Definitions,
    Err,
    Execution,
    NotPublishedYet,
    NotRead,
    Ok,
    Published,
    PublishedValue,
    Queue,
    Retention,
    Retry,
    TaskResult,
)

from .clients import (
    ArchiveSaved,
    ArchiveUnavailable,
    EngineOverloaded,
    PageCorrupted,
    PageRecognized,
    get_ocr_client,
)
from .domain import OcrProgress, OcrSummary, ScanDocumentInput, encode_page_chunk

OCR_QUEUE = Queue("document_ocr", priority=50)
OCR_PROGRESS = PublishedValue("ocr_progress", OcrProgress)


class PageCorruptedError(perennial.Error, code="PAGE_CORRUPTED"):
    page_number: int
    reason: str


class OcrTemporaryError(perennial.Error, code="OCR_TEMPORARY_ERROR"):
    detail: str


type OcrTaskError = PageCorruptedError | OcrTemporaryError

OCR_RETRY = Retry.exponential(
    max_attempts=6,
    base=timedelta(seconds=5),
    max_delay=timedelta(minutes=2),
    jitter_pct=15,
    on=(OcrTemporaryError, *PROCESS_LOSS_CODES),
)


@dataclass(frozen=True)
class ResumePoint:
    """Where a new attempt goes on: the first page to read and the characters read before it."""

    start_page: int
    total_chars: int


async def _read_resume_point(attempt: AsyncAttempt) -> ResumePoint | OcrTemporaryError:
    match await attempt.read_published(OCR_PROGRESS):
        case Published(previous):
            return ResumePoint(start_page=previous.pages_done + 1, total_chars=previous.total_chars)
        case NotPublishedYet():
            return ResumePoint(start_page=1, total_chars=0)
        case NotRead(reason):
            return OcrTemporaryError(detail=f"could not read checkpoint: {reason.code}")


async def _read_page(document_id: str, page_number: int) -> str | OcrTaskError:
    """The text of one page, or the error that ends the task."""
    match await get_ocr_client().read_page(document_id=document_id, page_number=page_number):
        case PageRecognized(text=page_text):
            return page_text
        case PageCorrupted(page_number=bad_page, reason=reason):
            return PageCorruptedError(page_number=bad_page, reason=reason)
        case EngineOverloaded(detail=detail):
            return OcrTemporaryError(detail=detail)


@perennial.task(
    "ocr_scanned_document",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=15),
    queue=OCR_QUEUE,
    retry=OCR_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=30),
    published=(OCR_PROGRESS,),
)
async def ocr_scanned_document(
    attempt: AsyncAttempt,
    doc: ScanDocumentInput,
) -> TaskResult[OcrSummary, OcrTaskError]:
    resume = await _read_resume_point(attempt)
    if isinstance(resume, OcrTemporaryError):
        return Err(resume)

    total_chars = resume.total_chars
    for page_no in range(resume.start_page, doc.total_pages + 1):
        page = await _read_page(doc.document_id, page_no)
        if isinstance(page, (PageCorruptedError, OcrTemporaryError)):
            return Err(page)

        # `output.write` and `publish` give no outcome (a decided rule): the body cannot see that the output hit its
        # bound or that the claim was lost. v9 stopped writing at the bound; here every page is written, Perennial
        # records the refused chunks, and the worker stops an attempt that lost its claim.
        await attempt.output.write(encode_page_chunk(page_no, page))
        total_chars += len(page)
        await attempt.publish(
            OCR_PROGRESS,
            OcrProgress(
                document_id=doc.document_id,
                pages_done=page_no,
                total_pages=doc.total_pages,
                total_chars=total_chars,
            ),
        )

    match await get_ocr_client().save_summary(
        document_id=doc.document_id,
        total_pages=doc.total_pages,
        total_chars=total_chars,
        idempotency_key=attempt.operation_key,
    ):
        case ArchiveSaved(archive_id=archive_id):
            return Ok(
                OcrSummary(
                    document_id=doc.document_id,
                    total_pages=doc.total_pages,
                    total_chars=total_chars,
                    archive_id=archive_id,
                )
            )
        case ArchiveUnavailable(detail=detail):
            return Err(OcrTemporaryError(detail=detail))


DEFINITIONS = Definitions(tasks=(ocr_scanned_document,))
