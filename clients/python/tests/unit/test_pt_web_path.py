# pyright: reportPrivateUsage=false
"""The cut of the mount path from the path of an ASGI request."""

from __future__ import annotations

import pytest

from horsies.core import web as web_mod


@pytest.mark.xfail(
    strict=True,
    reason="a path that only starts like the mount is kept whole: _strip_root_path('/monitoring2/x', '/monitoring') gives '/2/x' (it tests startswith with no check of a segment boundary)",
)
def test_a_path_that_only_starts_like_the_mount_is_kept_whole() -> None:
    assert web_mod._strip_root_path('/monitoring2/x', '/monitoring') == '/monitoring2/x'


@pytest.mark.parametrize(
    ('path', 'root_path', 'expected'),
    [
        ('/monitoring/api/meta', '/monitoring', '/api/meta'),
        ('/monitoring', '/monitoring', '/'),
        ('/monitoring/', '/monitoring', '/'),
        ('/api/meta', '/monitoring', '/api/meta'),
        ('/other/path', '/monitoring', '/other/path'),
    ],
    ids=['under_the_mount', 'the_mount_itself', 'the_mount_with_a_slash', 'not_under_the_mount', 'another_prefix'],
)
def test_the_mount_path_is_cut_only_from_a_path_under_it(path: str, root_path: str, expected: str) -> None:
    assert web_mod._strip_root_path(path, root_path) == expected
