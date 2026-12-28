"""The perf harness of Perennial with its tests, and the bounds that the clients
and the core share.

The harness uses test support of the Python client: its package ``tests``,
which is in ``clients/python/``. An import of this package appends that folder to
``sys.path``, so every entry point of a harness finds the package ``tests``:
a pytest run, ``python -m crossclient.perf``, and the processes that a harness
starts with this package on their import path. The folder goes last, not
first: an installed ``perennial`` keeps its place before the sources in
``clients/python/perennial/``.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Final

PYTHON_CLIENT_PROJECT: Final = Path(__file__).resolve().parents[1] / 'clients' / 'python'
"""The folder that holds the package ``tests`` of the Python client."""

if str(PYTHON_CLIENT_PROJECT) not in sys.path:
    sys.path.append(str(PYTHON_CLIENT_PROJECT))
