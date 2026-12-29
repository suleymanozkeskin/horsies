"""Refuses a native module of another build.

`perennial/__init__.py` calls the check directly after its import of `perennial._core`, so no other module of the package runs
with a native module that reads its calls in another way. The check covers each process: a worker and each of its children
import the package first.
"""

from __future__ import annotations

from types import ModuleType

from perennial._reasons import PerennialDefect


def refuse_another_build(native: ModuleType, package_build: str) -> None:
    """Returns when `native` has the build text `package_build`.

    Raises:
        PerennialDefect: `native` has another build text, or none (a build from before the check). The cause names both.
    """
    read_build_text = getattr(native, 'build_text', None)
    native_build = None if read_build_text is None else read_build_text()
    if native_build == package_build:
        return
    found = 'no build text' if native_build is None else f'the build {native_build!r}'
    raise PerennialDefect(
        'perennial._core',
        f'the native module {native.__file__} has {found}, and the package has the build {package_build!r}: '
        'install the package again, or build its native module from the same source',
    )
