"""Plain domain types for keyed_send. No Perennial name."""

from dataclasses import dataclass
from enum import Enum


class ReportFormat(Enum):
    PDF = "PDF"
    CSV = "CSV"
    PARQUET = "PARQUET"


@dataclass(frozen=True)
class ReportInput:
    report_id: str
    report_format: ReportFormat


@dataclass(frozen=True)
class ReportReady:
    download_url: str
