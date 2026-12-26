"""Idle network-namespace holder for pg-primary.

Stays alive across primary SIGKILL so the container IP, Ethernet ARP, and Docker DNS
entry remain present while drop rules silence all IPv4 traffic on the namespace.
"""

from __future__ import annotations

import signal
import sys
import threading


def main() -> int:
    stop = threading.Event()

    def _on_signal(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)
    stop.wait()
    return 0


if __name__ == '__main__':
    sys.exit(main())
