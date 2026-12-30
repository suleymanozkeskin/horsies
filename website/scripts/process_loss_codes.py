"""The sentence about `PROCESS_LOSS_CODES` on the errors page of each client, from the codes of the catalog.

`errors_reference.py` and `errors_reference_typescript.py` write it, so no page states a number or a code by hand.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final

LABEL: Final[str] = 'PROCESS_LOSS_CODES'
LOST: Final[str] = 'ATTEMPT_LOST_'


def listed(codes: Sequence[str]) -> str:
    return ', '.join(f'`{code}`' for code in codes)


def process_loss_text(in_the_set: Sequence[str], built_in: Sequence[str], retry_page: str) -> str:
    """The sentence for the set `in_the_set`. `built_in` holds every built-in code: a code of a lost attempt that the set
    leaves out is named, because its name alone suggests the opposite. `retry_page` is the address of the page about the
    retry policy."""
    left_out = [code for code in built_in if code.startswith(LOST) and code not in in_the_set]
    text = (
        f'`{LABEL}` holds the {len(in_the_set)} codes of an attempt that was lost with its process and that did not '
        f'cause the loss: {listed(in_the_set)}.'
    )
    if left_out:
        verb = 'is' if len(left_out) == 1 else 'are'
        text += f' {listed(left_out)} {verb} not in it: a retry policy names such a code itself.'
    return f'{text} See [Retry Policy]({retry_page}).'
