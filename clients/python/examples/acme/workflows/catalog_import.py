# clients/python/examples/acme/workflows/catalog_import.py
"""A long import, built to be cancelled.

The chunk nodes do not depend on each other. They share the capped `analytics`
queue, so most of them wait while a few run. Cancel the run while it goes to
stop the waiting chunks. The run completes when each chunk completed, and its
output is the last chunk.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from .. import tuning
from ..domain import CatalogChunk
from ..tasks.analytics import CatalogChunkInput, catalog_import_chunk
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class CatalogImportParams:
    import_id: str
    chunks: int
    """Number of chunk nodes. A value below 1 gives one chunk."""


_CHECK_PARAMS: Final[CatalogImportParams] = CatalogImportParams(
    import_id='IMPORT-CHECK', chunks=tuning.CATALOG_IMPORT_CHUNKS,
)


@perennial.graph(
    'catalog_import',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def catalog_import(
    g: GraphBuilder,
    params: CatalogImportParams,
) -> GraphEnd[CatalogChunk]:
    """Import a catalog in chunks."""
    nodes = [
        g.task(
            f'chunk_{index:02d}',
            catalog_import_chunk,
            CatalogChunkInput(import_id=params.import_id, chunk_index=index),
        )
        for index in range(max(1, params.chunks))
    ]
    return g.end(output=nodes[-1], completes_when=AllOf(*nodes))
