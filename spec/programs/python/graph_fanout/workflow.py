"""The process_batch graph: run-time fan-out over file names and fan-in summarize node."""

from datetime import timedelta

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd, Retention, outcomes_of

from .domain import BatchInput, BatchSummary, ProcessFileInput
from .shared import WORKFLOWS, SummarizeInput
from .tasks import process_file, summarize


@perennial.graph(
    "process_batch",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    queue=WORKFLOWS,
    retention=Retention.days(30),
    check_inputs=(
        BatchInput(file_names=("a.csv", "b.csv", "c.csv")),
        BatchInput(file_names=()),
    ),
)
def process_batch(g: GraphBuilder, input: BatchInput) -> GraphEnd[BatchSummary]:
    file_nodes = [
        g.task(f"file_{i}", process_file, ProcessFileInput(file_name=file_name))
        for i, file_name in enumerate(input.file_names)
    ]
    # The summary runs after every file node ended, with any outcome. With no file, it runs at once.
    all_ended = AllOf(*(node.ended() for node in file_nodes)) if file_nodes else None
    summary = g.task(
        "summarize",
        summarize,
        SummarizeInput(outcomes=outcomes_of(file_nodes)),
        waits_for=all_ended,
    )
    return g.end(output=summary, completes_when=AllOf(summary))
