"""Locator for the frozen v10 specification folder.

The folder is not part of the repository. `HORSIES_API_V10_DIR` names it; a test that needs the folder fails with
the variable name when the variable is not set or names a folder that does not exist.
"""

from __future__ import annotations

import pathlib

from tests import environment

V10_DIRECTORY_VARIABLE = 'HORSIES_API_V10_DIR'


def find_v10_root() -> pathlib.Path:
    named = environment.api_v10_directory_or_none()
    if named is None:
        raise FileNotFoundError(f'the frozen v10 specification folder is not named: set {V10_DIRECTORY_VARIABLE}')
    root = pathlib.Path(named)
    if not root.is_dir():
        raise FileNotFoundError(f'{V10_DIRECTORY_VARIABLE} names {named}, which is not a folder')
    return root


V10_ROOT: pathlib.Path = find_v10_root()
