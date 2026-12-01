"""The release line of this build, for tests that call the producer functions of the schema directly.

The core reads the line from the committed file ``core/contract/release_line``
at compile time (``RELEASE_LINE``, ``core/src/broker/release_line.rs``); this
module reads the same file. The install writes this line as the first line of
a database, so a test that installs the schema (through the core, or with the
chain text and :func:`settle_first_line_sql`) passes it to every producer
function (``horsies_enqueue_task``, ``horsies_cancel_task``, and the others
that take the writer's line as their last argument).
"""

from __future__ import annotations

from pathlib import Path
from typing import Final

_RELEASE_LINE_FILE: Final = (
    Path(__file__).resolve().parents[3] / 'core' / 'contract' / 'release_line'
)
"""The committed file of the cluster contract that holds the line."""

_LINE_MIN: Final = 1
_LINE_MAX: Final = 65535
"""The bounds of a release line (the SQL CHECK of ``horsies_release_line``)."""


def _read_release_line() -> int:
    """The line of the committed file: ASCII digits, one optional final
    newline, 1 to 65535. Raises ``ValueError`` with the file and the text
    for any other content: no test can run without the line."""
    text = _RELEASE_LINE_FILE.read_text(encoding='ascii')
    digits = text[:-1] if text.endswith('\n') else text
    if not digits.isdigit():
        raise ValueError(f'{_RELEASE_LINE_FILE} holds {text!r}, not a release line')
    line = int(digits)
    if not _LINE_MIN <= line <= _LINE_MAX:
        raise ValueError(f'{_RELEASE_LINE_FILE} holds {line}, outside 1 to 65535')
    return line


RELEASE_LINE: Final[int] = _read_release_line()
"""The release line of this build."""


def settle_first_line_sql() -> str:
    """The statement that writes the first line row of a database whose
    schema a test installed from the chain text, as the install writes it at
    the end of the chain (``horsies_settle_first_line``)."""
    return f'SELECT horsies_settle_first_line({RELEASE_LINE})'
