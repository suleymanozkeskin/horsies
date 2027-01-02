"""The musl rows of the platform list, as the matrix of .github/workflows/worker-on-musl.yml.

    python3 -I .github/scripts/musl_rows.py '<build_matrix of clients/typescript/tests/packages/matrix.ts>'

The build matrix has the images of Node and Bun, and .github/release-platforms.json has the fields of the wheel. The
Rust toolchain is that of rust-toolchain.toml. It prints one
line, `matrix=<JSON>`, for $GITHUB_OUTPUT. Exit codes: 0 printed, 1 no musl row, or a row that the build matrix does not have.
"""

from __future__ import annotations

import json
import sys
import tomllib
from pathlib import Path
from typing import Any, Final

REPOSITORY: Final[Path] = Path(__file__).resolve().parents[2]
PLATFORMS_FILE: Final[Path] = REPOSITORY / '.github/release-platforms.json'


def musl_rows(platforms: list[dict[str, Any]], builds: list[dict[str, Any]], rust_toolchain: str) -> list[dict[str, str]]:
    """One entry for each musl row. Raises KeyError for a row with no build: the two lists come from one commit."""
    build_of = {build['name']: build for build in builds}
    return [
        {
            'name': row['name'],
            'runner': row['runner'],
            'rust_target': row['rust_target'],
            'rust_toolchain': rust_toolchain,
            'platform': row['npm']['platform'],
            'node_image': build_of[row['name']]['node_image'],
            'bun_image': build_of[row['name']]['bun_image'],
            'python_image': row['wheel']['import_image'],
            'wheel_policy': row['wheel']['manylinux'],
        }
        for row in platforms
        if row['c_library'] == 'musl'
    ]


def main() -> int:
    platforms = json.loads(PLATFORMS_FILE.read_text(encoding='utf-8'))['platforms']
    toolchain = tomllib.loads((REPOSITORY / 'rust-toolchain.toml').read_text(encoding='utf-8'))['toolchain']['channel']
    rows = musl_rows(platforms, json.loads(sys.argv[1])['include'], toolchain)
    if not rows:
        print(f'::error::{PLATFORMS_FILE.name} has no musl row', file=sys.stderr)
        return 1
    print(f'matrix={json.dumps({"include": rows})}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
