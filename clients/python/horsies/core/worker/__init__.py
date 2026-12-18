"""Worker child host and Linux preload entry points."""

from __future__ import annotations

import importlib
import os
import sys
from typing import Any

from horsies._reasons import HorsiesDefect


def load_app_object(locator: str) -> Any:
    """Import a Python horsies app object from `'module.path:attr'` or `'module.path'`."""
    if not locator:
        raise HorsiesDefect('worker', 'the app locator is empty')
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    if ':' in locator:
        mod_name, attr_path = locator.split(':', 1)
    else:
        mod_name, attr_path = locator, 'app'
    mod = importlib.import_module(mod_name)
    obj: Any = mod
    for part in attr_path.split('.'):
        # kein-slop: ignore[no-dynamic-getattr] -- the locator names the attribute path of the app object
        obj = getattr(obj, part)
    return obj
