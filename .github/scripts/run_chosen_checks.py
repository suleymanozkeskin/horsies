#!/usr/bin/env python3
"""Runs the commands of the chosen targets that one job of a workflow holds, and nothing else.

    CHOSEN='["<target>", ...]' python3 -I .github/scripts/run_chosen_checks.py <job>

CHOSEN is the output `targets` of scripts/repository_graph.py --jobs. The commands stand in scripts/repository_graph.toml and run from the
root of the repository, each to its end, also after a red one. A target without a command has a step of its own in the job.
Exit 0: each is green. 1: one is red. 2: a wrong call, a name that is no target, or no target of this job.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY / 'scripts'))

from repository_graph import DECLARED, command_of  # noqa: E402


def main(arguments: list[str]) -> int:
    declared = tomllib.loads(DECLARED.read_text(encoding='utf-8'))
    chosen = json.loads(os.environ.get('CHOSEN', 'null'))
    if len(arguments) != 1 or arguments[0] not in declared['jobs'] or not isinstance(chosen, list):
        print('usage: CHOSEN=<JSON list of targets> run_chosen_checks.py <job>', file=sys.stderr)
        return 2
    of_the_job = declared['jobs'][arguments[0]]['targets']
    unknown = [name for name in chosen if not isinstance(name, str) or name not in declared['targets'] and not name.endswith(': unit tests')]
    if unknown or not set(chosen) & set(of_the_job):
        print(f'::error::no target of the job {arguments[0]} is chosen, or these are no targets: {unknown}', file=sys.stderr)
        return 2
    red = 0
    for name in of_the_job:
        if name not in chosen or 'command' not in declared['targets'][name]:
            continue
        began = time.monotonic()
        print(f'::group::{name}', flush=True)
        done = subprocess.run(command_of(declared['targets'][name], declared), cwd=REPOSITORY, check=False)
        print('::endgroup::', flush=True)
        print(f'{"green" if done.returncode == 0 else "RED"}  {time.monotonic() - began:5.1f} s  {name}', flush=True)
        if done.returncode != 0:
            print(f'::error::{name}: exit {done.returncode}', flush=True)
            red = 1
    return red


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
