"""Runs the v10 parity checker on the real client sources instead of the projection stubs.

Usage: python tools/check_parity_real.py <api/v10 directory> [--verbose]
The checker of `api/v10/tools/check_parity.py` reads `*.pyi` files with `ast`; this wrapper copies the `*.py` files of
`clients/python/horsies` to a scratch folder as `*.pyi` and points the checker at it. Exit codes are the checker's own: 0 no difference, 1 differences.
"""

from __future__ import annotations

import importlib.util
import shutil
import sys
import tempfile
from pathlib import Path

PACKAGE = Path(__file__).resolve().parent.parent / 'horsies'


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    api_dir = Path(argv[1]).resolve()
    checker_path = api_dir / 'tools' / 'check_parity.py'
    spec = importlib.util.spec_from_file_location('check_parity', checker_path)
    if spec is None or spec.loader is None:
        print(f'cannot load {checker_path}')
        return 2
    sys.path.insert(0, str(checker_path.parent))
    module = importlib.util.module_from_spec(spec)
    sys.modules['check_parity'] = module
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory(prefix='horsies-parity-') as scratch:
        for source in sorted(PACKAGE.glob('*.py')):
            _ = shutil.copyfile(source, Path(scratch) / (source.stem + '.pyi'))
        module.PYTHON_PACKAGE = Path(scratch)
        sys.argv = ['check_parity.py', '--language', 'python', *argv[2:]]
        return int(module.main())


if __name__ == '__main__':
    raise SystemExit(main(sys.argv))
