"""The entry points of a worker child process and of the preload process of a Linux worker."""

from __future__ import annotations

import importlib
import os
import sys
from perennial._reasons import PerennialDefect


def load_app_object(locator: str) -> object:
    """Import a Python Perennial app object from `'module.path:attr'` or `'module.path'`."""
    if not locator:
        raise PerennialDefect('worker', 'the app locator is empty')
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    if ':' in locator:
        mod_name, attr_path = locator.split(':', 1)
    else:
        mod_name, attr_path = locator, 'app'
    mod = importlib.import_module(mod_name)
    obj: object = mod
    for part in attr_path.split('.'):
        # kein-slop: ignore[no-dynamic-getattr] -- the locator names the attribute path of the app object
        obj = getattr(obj, part)
    return obj
