# clients/python/examples/acme/workflows/__init__.py
"""Acme Clothing's workflows. Each one is a graph: the input decides its shape."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

GRAPH_DEADLINE: Final[timedelta] = timedelta(hours=1)
"""The deadline of a run of each Acme graph."""
