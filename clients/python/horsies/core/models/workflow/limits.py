"""Bounds on the size of a workflow tree.

Both bounds fail closed:

- A ``GraphWorkflowSpec`` with more than ``MAX_WORKFLOW_NODES`` nodes is refused
  when it is built, with ``HRS-038``.
- A child workflow deeper than ``MAX_SUBWORKFLOW_DEPTH`` is not started. Its
  ``GraphWorkflowNode`` fails with ``CHILD_GRAPH_DEPTH_LIMIT_REACHED``, and the
  ``on_error`` policy of the parent workflow applies. ``horsies check`` reports
  ``HRS-036`` for a nesting that passes the bound for certain; see
  ``nesting_check``.
"""

from __future__ import annotations

from horsies._catalog.workflow_bounds import (
    MAX_SUBWORKFLOW_DEPTH as _MAX_SUBWORKFLOW_DEPTH,
    MAX_WORKFLOW_NODES as _MAX_WORKFLOW_NODES,
)

MAX_SUBWORKFLOW_DEPTH = _MAX_SUBWORKFLOW_DEPTH
"""The greatest depth of a child workflow, from horsies-core.

A top-level workflow has depth 0. A child workflow has the depth of its
parent plus 1.
"""

MAX_WORKFLOW_NODES = _MAX_WORKFLOW_NODES
"""The most nodes that one ``GraphWorkflowSpec`` holds, from horsies-core."""
