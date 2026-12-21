from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class PageRecognized:
    text: str


@dataclass(frozen=True)
class PageCorrupted:
    page_number: int
    reason: str


@dataclass(frozen=True)
class EngineOverloaded:
    detail: str


type PageOcrOutcome = PageRecognized | PageCorrupted | EngineOverloaded


@dataclass(frozen=True)
class ArchiveSaved:
    archive_id: str


@dataclass(frozen=True)
class ArchiveUnavailable:
    detail: str


type ArchiveOutcome = ArchiveSaved | ArchiveUnavailable


class OcrClient(Protocol):
    async def read_page(self, *, document_id: str, page_number: int) -> PageOcrOutcome: ...

    async def save_summary(
        self,
        *,
        document_id: str,
        total_pages: int,
        total_chars: int,
        idempotency_key: str,
    ) -> ArchiveOutcome: ...


_ocr_client: OcrClient | None = None


def configure_ocr_client(client: OcrClient) -> None:
    global _ocr_client
    _ocr_client = client


def get_ocr_client() -> OcrClient:
    if _ocr_client is None:
        raise RuntimeError("OCR client not configured")
    return _ocr_client
