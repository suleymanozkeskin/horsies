"""Outside report generator client for keyed_send. Declared, not implemented. No Perennial name."""

from dataclasses import dataclass
from typing import Protocol

from .domain import ReportFormat


@dataclass(frozen=True)
class ReportBuildOutcome:
    download_url: str
    source_unavailable: bool
    source_code: str


class ReportStoreClient(Protocol):
    async def build_report(
        self,
        *,
        report_id: str,
        report_format: ReportFormat,
        idempotency_key: str,
    ) -> ReportBuildOutcome: ...


report_store: ReportStoreClient
