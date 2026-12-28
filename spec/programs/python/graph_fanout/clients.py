"""Outside file processor client for graph_fanout. Declared, not implemented. No Perennial name."""

from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class FileCheckOutcome:
    byte_count: int
    corrupt: bool
    reason: str


class FileProcessorClient(Protocol):
    async def process(self, *, file_name: str) -> FileCheckOutcome: ...


file_processor: FileProcessorClient
