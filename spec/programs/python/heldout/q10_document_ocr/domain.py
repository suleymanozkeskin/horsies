from dataclasses import dataclass

from perennial import OutputPosition


@dataclass(frozen=True)
class ScanDocumentInput:
    document_id: str
    total_pages: int


@dataclass(frozen=True)
class OcrProgress:
    document_id: str
    pages_done: int
    total_pages: int
    total_chars: int


@dataclass(frozen=True)
class OcrSummary:
    document_id: str
    total_pages: int
    total_chars: int
    archive_id: str


@dataclass(frozen=True)
class StreamedPage:
    chunk_number: int
    page_number: int
    text: str


def encode_page_chunk(page_number: int, text: str) -> bytes:
    return f"{page_number}\n{text}".encode("utf-8")


def decode_page_chunk(chunk_number: int, data: bytes) -> StreamedPage:
    raw = data.decode("utf-8")
    head, _, body = raw.partition("\n")
    return StreamedPage(chunk_number=chunk_number, page_number=int(head), text=body)


@dataclass(frozen=True)
class PagesBatch:
    pages: tuple[StreamedPage, ...]
    next_cursor: OutputPosition
    truncated_at_limit: bool


@dataclass(frozen=True)
class NoNewPageYet:
    state: str


@dataclass(frozen=True)
class OcrJobFinished:
    end_kind: str


@dataclass(frozen=True)
class OcrPollRefused:
    code: str
    detail: str


type PageStreamUpdate = PagesBatch | NoNewPageYet | OcrJobFinished | OcrPollRefused


@dataclass(frozen=True)
class ProgressSnapshot:
    progress: OcrProgress
    token_text: str
    skipped: int


@dataclass(frozen=True)
class ProgressUnchanged:
    state: str


type ProgressUpdate = ProgressSnapshot | ProgressUnchanged | OcrJobFinished | OcrPollRefused


@dataclass(frozen=True)
class FinalOcrOutcome:
    summary: OcrSummary | None
    status: str
    detail: str
