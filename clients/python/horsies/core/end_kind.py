"""The end kind of a run, read from the text that the core gave."""

from __future__ import annotations

from horsies._reasons import HorsiesDefect
from horsies._runs import RunEndKind


def run_end_kind_of(text: str, subject: str) -> RunEndKind:
    """The end kind named by the core. A kind this client does not know is a defect of the client build: it raises
    `HorsiesDefect` with the subject and the text."""
    try:
        return RunEndKind(text)
    except ValueError:
        raise HorsiesDefect(subject, f'the core gave the end kind {text!r}, which this client does not know') from None
