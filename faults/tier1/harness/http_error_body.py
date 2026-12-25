"""The body of an HTTP answer with an error status, for the HTTP clients of the fault harness."""

from __future__ import annotations

import http.client
import urllib.error


class ErrorBodyNotRead(OSError):
    """The status line of an error answer came, and its body did not: the read timed out or the connection broke.

    The text names the method, the URL, the status and the cause.
    """

    def __init__(self, *, method: str, url: str, status: int, cause: OSError | http.client.HTTPException) -> None:
        super().__init__(
            f'{method} {url} answered HTTP {status}, and its body was not read: {type(cause).__name__}: {cause}',
        )
        self.status = status


def read_error_body(answer: urllib.error.HTTPError, *, method: str, url: str) -> bytes:
    """Read the body of `answer`, the error answer of `method` on `url`.

    `urlopen` raises an error status as an exception, so its body is read inside an `except` block. An error of that
    read reaches no other handler of the same `try`, and its own text names no request. The connection is closed after the
    read.

    Raises:
        ErrorBodyNotRead: the read timed out (`TimeoutError`), the connection broke (`OSError`), or it closed before the
            whole body came (`http.client.IncompleteRead`, which is no `OSError`).
    """
    with answer:
        try:
            return answer.read()
        except (OSError, http.client.HTTPException) as cause:
            raise ErrorBodyNotRead(method=method, url=url, status=answer.code, cause=cause) from cause
