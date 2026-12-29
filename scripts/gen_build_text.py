"""Writes the build text of the Python and the TypeScript client into the package and into its native module.

At load, the package compares its text with the text of the native module. A native module of another build would read
the calls of the package in another way, so a difference stops the process before it takes any work.

The text is the package version and a digest of the files that both sides must agree on: the generated catalogs of the
package and the sources of the native module. A change of the core that touches neither has the same text until the
version changes.

Usage: python3 -I scripts/gen_build_text.py [--check]
Exit 0: the files are written, or with --check they are current. Exit 1: with --check, a file is stale (listed).
"""

from __future__ import annotations

import hashlib
import json
import sys
import tomllib
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PYTHON = ROOT / 'clients/python'
TYPESCRIPT = ROOT / 'clients/typescript'
NATIVE_FILE_NAME = 'build_text.rs'
DIGEST_CHARACTERS = 16
"""64 bits of the digest: the text tells builds of one repository apart, it guards against no attacker."""


@dataclass(frozen=True)
class Client:
    version: str
    catalog_files: tuple[Path, ...]
    bridge: Path
    package_file: Path
    package_text: Callable[[str], str]


def python_module(text: str) -> str:
    return (
        '# Written by scripts/gen_build_text.py. Do not edit.\n'
        '"""The build that the native module `perennial._core` must come from."""\n\n'
        f"BUILD_TEXT = '{text}'\n"
    )


def typescript_module(text: str) -> str:
    return (
        '// Written by scripts/gen_build_text.py. Do not edit.\n\n'
        '/** The build that the native addon must come from. */\n'
        f'export const BUILD_TEXT = {json.dumps(text)};\n'
    )


def native_module(text: str) -> str:
    return (
        '// Written by scripts/gen_build_text.py. Do not edit.\n\n'
        '/// The build of the package that this module belongs to.\n'
        f'pub(crate) const BUILD_TEXT: &str = {json.dumps(text)};\n'
    )


def clients() -> tuple[Client, ...]:
    pyproject = tomllib.loads((PYTHON / 'pyproject.toml').read_text(encoding='utf-8'))
    manifest = json.loads((TYPESCRIPT / 'perennial/package.json').read_text(encoding='utf-8'))
    return (
        Client(
            version=pyproject['project']['version'],
            catalog_files=tuple((PYTHON / 'perennial/_catalog').glob('*.py')),
            bridge=PYTHON / 'bridge/src',
            package_file=PYTHON / 'perennial/_build_text.py',
            package_text=python_module,
        ),
        Client(
            version=manifest['version'],
            catalog_files=tuple((TYPESCRIPT / 'perennial/src/_catalog').glob('*.ts')),
            bridge=TYPESCRIPT / 'bridge/src',
            package_file=TYPESCRIPT / 'perennial/src/native/build_text.ts',
            package_text=typescript_module,
        ),
    )


def build_text_of(client: Client) -> str:
    sources = [path for path in client.bridge.rglob('*.rs') if path != client.bridge / NATIVE_FILE_NAME]
    digest = hashlib.sha256()
    for path in sorted((*client.catalog_files, *sources), key=lambda path: path.relative_to(ROOT).as_posix()):
        content = path.read_bytes()
        digest.update(f'{path.relative_to(ROOT).as_posix()} {len(content)}\n'.encode())
        digest.update(content)
    return f'{client.version} {digest.hexdigest()[:DIGEST_CHARACTERS]}'


def files_of(client: Client) -> dict[Path, str]:
    text = build_text_of(client)
    return {client.package_file: client.package_text(text), client.bridge / NATIVE_FILE_NAME: native_module(text)}


def main(arguments: list[str]) -> int:
    match arguments:
        case []:
            check = False
        case ['--check']:
            check = True
        case _:
            print(__doc__)
            return 2
    wanted = {path: text for client in clients() for path, text in files_of(client).items()}
    stale = [path for path, text in wanted.items() if not path.is_file() or path.read_text(encoding='utf-8') != text]
    if check:
        for path in stale:
            print(f'{path.relative_to(ROOT)} is stale: run python3 -I scripts/gen_build_text.py')
        return 1 if stale else 0
    for path in stale:
        path.write_text(wanted[path], encoding='utf-8')
        print(f'wrote {path.relative_to(ROOT)}')
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
