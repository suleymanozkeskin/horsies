"""Starts a module of Perennial in a child whose interpreter does not find every folder of the worker (`import_path.py`).

The worker runs this file by its path: `python <options> start_with_import_path.py <JSON list of the import path> <module>
<words>`. It gives `sys.path` the entries of the worker, then runs the module as `python -m <module> <words>` does.

It imports nothing of perennial: before the path is set, that import can fail or find another copy of the library.
"""

import sys

# Python put the folder of this file first. Its modules must not stand for a module of the standard library.
if not sys.flags.safe_path:
    del sys.path[0]

import json  # noqa: E402 -- after the line above
import os  # noqa: E402
import runpy  # noqa: E402


def main() -> None:
    """Sets the import path and runs the module. The first entry is the current folder, as `-m` gives it."""
    path_text, module, *words = sys.argv[1:]
    entries: list[str] = json.loads(path_text)
    sys.path[:] = entries if sys.flags.safe_path else [os.getcwd(), *entries]
    sys.argv = [sys.argv[0], *words]
    runpy.run_module(module, run_name='__main__', alter_sys=True)


if __name__ == '__main__':
    main()
