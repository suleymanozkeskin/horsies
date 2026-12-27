"""Shared Perennial declarations for graph_fanout: queues, declared error and fan-in input."""

from dataclasses import dataclass

import perennial
from perennial import Queue
from perennial.sets import NodeOutcome

FILES = Queue("files", priority=1)
WORKFLOWS = Queue("batch_workflows", priority=2)


class FileCorrupt(perennial.Error, code="FILE_CORRUPT"):
    file_name: str
    reason: str


@dataclass(frozen=True)
class SummarizeInput:
    outcomes: tuple[NodeOutcome[int, FileCorrupt], ...]
