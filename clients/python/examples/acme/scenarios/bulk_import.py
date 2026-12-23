# clients/python/examples/acme/scenarios/bulk_import.py
"""Start a long import, so that you can cancel it.

    uv run python -m examples.acme.scenarios bulk-import

The chunk nodes share the capped `analytics` queue, so the run takes a while.
Open its address and cancel it while chunks wait.
"""

from __future__ import annotations

from .. import tuning
from ..settings import DATABASE
from ..workflows.catalog_import import CatalogImportParams, catalog_import
from . import bullet, heading, run_url, say, start


def run() -> int:
    """Start one catalog import. Returns a process exit code."""
    heading('Acme Clothing: bulk import')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    import_id = 'IMP-0001'
    run_id = start(
        catalog_import,
        CatalogImportParams(import_id=import_id, chunks=tuning.CATALOG_IMPORT_CHUNKS),
    )
    if run_id is None:
        return 1
    say(f'{import_id}: {tuning.CATALOG_IMPORT_CHUNKS} chunks, run {run_id}')

    heading('what to watch')
    bullet(run_url(run_id))
    bullet('cancel the run from that page while it goes')
    bullet('the chunks that wait do not start')
    return 0
