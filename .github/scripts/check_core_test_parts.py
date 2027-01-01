"""Every unit test of the core is in one part of the job core-tests, and no part has a test that is not there.

    check_core_test_parts.py <archive of build-core-tests.sh>

It asks the test programs themselves for the names, once with no filter and once with the arguments of each part in tests.yml. A test in no
part would never run and nothing would be red, so the job that builds the programs runs this check.
"""

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PART = re.compile(r'^ +- name: (?P<name>.+)\n +threads: \d+\n +tests: "(?P<tests>[^"]+)"$', re.MULTILINE)


def parts() -> dict[str, list[str]]:
    """The arguments of each part, from the text of the workflow: the runner has no YAML reader for `python3 -I`."""
    text = (ROOT / '.github/workflows/tests.yml').read_text(encoding='utf-8')
    return {found['name']: found['tests'].split() for found in PART.finditer(text)}


def names(program: Path, folder: Path, arguments: list[str]) -> list[str]:
    listed = subprocess.run([str(program), '--list', '--format', 'terse', *arguments], cwd=folder, capture_output=True, text=True, check=True)
    return [line.removesuffix(': test') for line in listed.stdout.splitlines() if line.endswith(': test')]


def main() -> int:
    filters = parts()
    programs = subprocess.run([sys.executable, '-I', str(ROOT / '.github/scripts/core_crates.py'), 'programs'], capture_output=True, text=True, check=True)
    faults, whole, in_parts = [], 0, Counter[str]()
    with tempfile.TemporaryDirectory() as unpacked:
        unpack = 'set -o pipefail; zstd -q -d -c "$1" | tar -C "$2" -xf -'
        subprocess.run(['bash', '-c', unpack, 'unpack', sys.argv[1], unpacked], check=True)
        for line in programs.stdout.splitlines():
            package, _library, folder = line.split('\t')
            program = Path(unpacked) / f'{package}-tests'
            every = Counter(names(program, ROOT / folder, []))
            whole += every.total()
            found = Counter[str]()
            for name, arguments in filters.items():
                own = names(program, ROOT / folder, arguments)
                in_parts[name] += len(own)
                found.update(own)
            faults += [f'{package}: {test} is in {found[test]} parts' for test in every if found[test] != 1]
    for name, count in in_parts.items():
        print(f'{count:6} tests in {name}')
    print(f'{whole:6} tests in the programs, {in_parts.total()} in the {len(filters)} parts')
    for fault in faults[:40]:
        print(f'::error::{fault}')
    return 1 if faults or not whole or len(filters) < 2 else 0


if __name__ == '__main__':
    sys.exit(main())
