"""The package and its native module come from one build: the build texts are current, and a difference is a defect."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

import perennial
import perennial._core as _core
from perennial._build_check import refuse_another_build
from perennial._build_text import BUILD_TEXT

_REPOSITORY = Path(__file__).resolve().parents[4]


def _native(build_text: str | None) -> ModuleType:
    native = ModuleType('perennial._core')
    native.__file__ = '/site-packages/perennial/_core.abi3.so'
    if build_text is not None:
        setattr(native, 'build_text', lambda: build_text)
    return native


def test_the_build_texts_of_both_clients_are_current() -> None:
    tool = _REPOSITORY / 'scripts' / 'gen_build_text.py'
    checked = subprocess.run([sys.executable, '-I', str(tool), '--check'], capture_output=True, text=True, timeout=60)
    assert checked.returncode == 0, checked.stdout + checked.stderr


def test_the_native_module_of_this_package_passes() -> None:
    assert _core.build_text() == BUILD_TEXT
    refuse_another_build(_core, BUILD_TEXT)


@pytest.mark.parametrize(
    ('native_text', 'found'),
    [('0.9.0 of another source', "the build '0.9.0 of another source'"), (None, 'no build text')],
    ids=['another-text', 'a-module-from-before-the-check'],
)
def test_a_native_module_of_another_build_is_a_defect_that_names_both(native_text: str | None, found: str) -> None:
    with pytest.raises(perennial.PerennialDefect) as refused:
        refuse_another_build(_native(native_text), BUILD_TEXT)
    assert refused.value.subject == 'perennial._core'
    assert found in refused.value.cause and repr(BUILD_TEXT) in refused.value.cause, refused.value.cause
    assert '/site-packages/perennial/_core.abi3.so' in refused.value.cause
