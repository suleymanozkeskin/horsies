# clients/python/examples/acme/queues.py
"""The four Acme queues.

Priority 1 is claimed first. A cap bounds the work claimed or running at once
on the queue, for the whole cluster: more workers do not raise it.
"""

from __future__ import annotations

from typing import Final

from perennial import Cap, Queue

QUEUE_PAYMENTS: Final[Queue] = Queue('payments', priority=1, cap=Cap.at_most(4))
QUEUE_FULFILLMENT: Final[Queue] = Queue('fulfillment', priority=10, cap=Cap.at_most(8))
QUEUE_NOTIFICATIONS: Final[Queue] = Queue('notifications', priority=50, cap=Cap.at_most(6))
QUEUE_ANALYTICS: Final[Queue] = Queue('analytics', priority=90, cap=Cap.at_most(4))
