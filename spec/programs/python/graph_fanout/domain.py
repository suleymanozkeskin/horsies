"""Plain domain records for graph_fanout. No Perennial name."""

from dataclasses import dataclass


@dataclass(frozen=True)
class BatchInput:
    file_names: tuple[str, ...]


@dataclass(frozen=True)
class ProcessFileInput:
    file_name: str


@dataclass(frozen=True)
class BatchSummary:
    good_files: int
    corrupt_files: int
    unfinished_files: int
    total_bytes: int
