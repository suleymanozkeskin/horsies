"""Shared horsies declarations for graph_fanout: queues, declared error and fan-in input."""

from dataclasses import dataclass

import horsies
from horsies import Queue
from horsies.sets import NodeOutcome

FILES = Queue("files", priority=1)
WORKFLOWS = Queue("batch_workflows", priority=2)


class FileCorrupt(horsies.Error, code="FILE_CORRUPT"):
    file_name: str
    reason: str


@dataclass(frozen=True)
class SummarizeInput:
    outcomes: tuple[NodeOutcome[int, FileCorrupt], ...]
