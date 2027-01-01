"""Writes the licences of the third-party code in the native modules: clients/python/THIRD_PARTY_LICENSES for the wheel and
clients/typescript/bridge/THIRD_PARTY_LICENSES for each npm platform package.

A native module holds crates, and the build of the web UI with its npm packages. The part for the npm packages is
core/THIRD_PARTY_LICENSES, which `bun run build` in webui/ writes; the crate perennial-core ships that file as it is.

Usage: python3 -I scripts/third_party_licences.py            writes both files. Needs cargo-about (VERSION_OF_CARGO_ABOUT).
       python3 -I scripts/third_party_licences.py --check    compares, writes nothing. Needs cargo only.

--check compares the crates with their versions and licences, and the whole part for the npm packages. A crate version on
crates.io never changes, so a file with the same crates has the same texts.
Exit status: 0. 1 with the cause: a stale or missing file, a licence that licences/about.toml does not accept, a target
that is missing there, or a tool that failed. After 1, a file is either the old one or the complete new one.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from collections import defaultdict
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SETTINGS = ROOT / 'licences/about.toml'
PLATFORMS = ROOT / '.github/release-platforms.json'
WEB_UI_NOTICE = ROOT / 'core/THIRD_PARTY_LICENSES'
VERSION_OF_CARGO_ABOUT = '0.9.3'
LINE = '-' * 80
CRATES_TITLE = 'Crates that are compiled into the native module'
LICENCE_FILE = re.compile(r'(licen[cs]e|copying|notice|unlicense)', re.IGNORECASE)
NOTICE_FILE = re.compile(r'notice', re.IGNORECASE)
BLANK_HOLDER = re.compile(r'Copyright (\(c\) )?<year> <(owner|copyright holders)>')


class NoticeError(Exception):
    """A file or a tool that stops the program. The text names the subject and the cause."""


@dataclass(frozen=True, slots=True)
class NativeModule:
    """A native module that is published, and the notice of its packages."""

    package: str
    manifest: Path
    features: tuple[str, ...]
    notice: Path
    holder: str


NATIVE_MODULES = (
    NativeModule(
        package='perennial-python',
        manifest=ROOT / 'clients/python/bridge/Cargo.toml',
        features=('extension-module',),
        notice=ROOT / 'clients/python/THIRD_PARTY_LICENSES',
        holder='the wheel perennial-engine',
    ),
    NativeModule(
        package='perennial-typescript',
        manifest=ROOT / 'clients/typescript/bridge/Cargo.toml',
        features=(),
        notice=ROOT / 'clients/typescript/bridge/THIRD_PARTY_LICENSES',
        holder='each npm package perennial-engine-<platform>',
    ),
)


@dataclass(frozen=True, slots=True, order=True)
class Crate:
    name: str
    version: str


class Origin(Enum):
    """Where a licence text comes from. The value stands in the notice after the name of the licence."""

    CRATE = ''
    STANDARD_TEXT = ' (these crates ship no text; this is the standard text of the licence that they declare)'


@dataclass(frozen=True, slots=True)
class LicenceText:
    """One licence text and the crates that have it."""

    licence: str
    origin: Origin
    text: str
    crates: tuple[Crate, ...]


def output_of(command: list[str]) -> str:
    """What `command` prints in the repository. Raises NoticeError when it cannot start or fails."""
    try:
        done = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, check=False)
    except FileNotFoundError as error:
        raise NoticeError(f'{command[0]} is not installed') from error
    if done.returncode != 0:
        raise NoticeError(f'`{" ".join(command)}` ended with {done.returncode}:\n{done.stderr}')
    return done.stdout


def targets_of_the_release(settings: str, platforms: str) -> tuple[str, ...]:
    """The targets in the settings. Raises NoticeError when they are not the targets of the release platforms. Pure."""
    listed = tuple(sorted(tomllib.loads(settings)['targets']))
    released = tuple(sorted({row['rust_target'] for row in json.loads(platforms)['platforms']}))
    if listed != released:
        raise NoticeError(f'licences/about.toml has the targets {listed}, .github/release-platforms.json has {released}')
    return listed


def cleaned(text: str) -> str:
    """One form for every text: no carriage return, no space at a line end, no empty line at the start or the end. Pure."""
    return '\n'.join(line.rstrip() for line in text.replace('\r', '').split('\n')).strip('\n')


def own_files(crate_folder: Path, names: re.Pattern[str]) -> str:
    """The text of the files of a crate whose names match, in the order of the names. Empty when there is none."""
    files = sorted(file for file in crate_folder.iterdir() if file.is_file() and names.match(file.name))
    return '\n\n'.join(cleaned(file.read_text(encoding='utf-8')) for file in files)


def text_for(crate: dict[str, Any], found: str, *, from_the_crate: bool) -> tuple[Origin, str]:
    """The text to print for one crate and one licence, and where it comes from. Reads the folder of the crate.

    `found` is the text of cargo-about. It is the text of a file of the crate, or the standard text of the licence with a
    blank holder when no file was recognised.
    """
    folder = Path(crate['manifest_path']).parent
    if from_the_crate:
        notice = own_files(folder, NOTICE_FILE)
        return Origin.CRATE, '\n\n'.join(part for part in (cleaned(found), notice) if part)
    own = own_files(folder, LICENCE_FILE)
    if own:
        return Origin.CRATE, own
    authors = ', '.join(author.split(' <')[0] for author in crate['authors']) or f'the authors of {crate["name"]}'
    return Origin.STANDARD_TEXT, BLANK_HOLDER.sub(f'Copyright (c) {authors}', cleaned(found))


def texts_of(about: str) -> tuple[LicenceText, ...]:
    """The licence texts for the JSON answer of cargo-about, without the crates of this repository. Reads the crates.

    Raises NoticeError for a text whose copyright line is still blank.
    """
    crates_of: defaultdict[tuple[str, Origin, str], set[Crate]] = defaultdict(set)
    for licence in json.loads(about)['licenses']:
        for use in licence['used_by']:
            facts = use['crate']
            # A crate of this repository has no source.
            if facts['source'] is None:
                continue
            crate = Crate(facts['name'], facts['version'])
            origin, text = text_for(facts, licence['text'], from_the_crate=licence['source_path'] is not None)
            if BLANK_HOLDER.search(text):
                raise NoticeError(f'{crate.name} {crate.version}: the {licence["id"]} text has a blank copyright line')
            crates_of[licence['id'], origin, text].add(crate)
    return tuple(
        LicenceText(licence, origin, text, tuple(sorted(crates)))
        for (licence, origin, text), crates in sorted(crates_of.items(), key=lambda entry: (entry[0][0], sorted(entry[1]), entry[0][2]))
    )


def list_of_crates(crates: set[Crate]) -> str:
    """The list at the start of the part for the crates: one line for each crate. Pure."""
    return '\n'.join(f'{crate.name} {crate.version}' for crate in sorted(crates))


def start_of(module: NativeModule, crates: set[Crate]) -> str:
    """The notice up to the first licence text. `--check` compares it. Pure."""
    return (
        f'Licences of the third-party code in {module.holder}\n\n'
        'Written by scripts/third_party_licences.py. Do not edit.\n'
        'The native module holds crates of crates.io, and the web UI with packages of the npm registry.\n\n'
        f'{CRATES_TITLE}\n\n{list_of_crates(crates)}\n\n'
    )


def end_of(web_ui: str) -> str:
    """The notice after the last licence text of a crate. `--check` compares it. Pure."""
    return f'\n\n{LINE}\n\n{web_ui}'


def notice_of(module: NativeModule, texts: tuple[LicenceText, ...], web_ui: str) -> str:
    """The whole notice. Pure."""
    parts = [f'{LINE}\n{text.licence}{text.origin.value}\n{list_of_crates(set(text.crates))}\n\n{text.text}' for text in texts]
    crates = {crate for text in texts for crate in text.crates}
    return start_of(module, crates) + '\n\n'.join(parts) + end_of(web_ui)


def crates_in(module: NativeModule, targets: tuple[str, ...]) -> set[Crate]:
    """The crates of other people that cargo compiles into the module, on all targets. Reads the lock file."""
    crates: set[Crate] = set()
    for target in targets:
        command = ['cargo', 'tree', '--locked', '--package', module.package, '--edges', 'normal', '--target', target]
        command += ['--prefix', 'none', '--no-dedupe', '--format', '{p}']
        command += ['--features', ','.join(module.features)] if module.features else []
        for line in output_of(command).splitlines():
            # `name v1.2.3`, then `(proc-macro)` or, for a crate of this repository, its folder.
            name, version, *rest = line.split(' ')
            if not any(word.startswith('(/') for word in rest):
                crates.add(Crate(name, version.removeprefix('v')))
    return crates


def text_of(file: Path) -> str:
    if not file.is_file():
        raise NoticeError(f'{file.relative_to(ROOT)} is missing')
    return file.read_text(encoding='utf-8')


def write(module: NativeModule, targets: tuple[str, ...], web_ui: str) -> None:
    """Writes the notice of `module`. Raises NoticeError when cargo-about left a crate out."""
    command = ['cargo', 'about', 'generate', '--format', 'json', '--locked', '--fail', '--config', str(SETTINGS)]
    command += ['--manifest-path', str(module.manifest)]
    command += ['--features', ','.join(module.features)] if module.features else []
    texts = texts_of(output_of(command))
    named = {crate for text in texts for crate in text.crates}
    compiled = crates_in(module, targets)
    if named != compiled:
        raise NoticeError(
            f'{module.package}: without a licence text: {sorted(compiled - named)}; not compiled in: {sorted(named - compiled)}',
        )
    module.notice.write_text(notice_of(module, texts, web_ui), encoding='utf-8')


def check(module: NativeModule, targets: tuple[str, ...], web_ui: str) -> None:
    """Raises NoticeError when the committed notice of `module` is stale or missing."""
    notice = text_of(module.notice)
    if not notice.startswith(start_of(module, crates_in(module, targets))):
        raise NoticeError(f'{module.notice.relative_to(ROOT)} is stale: its crates are not the crates of Cargo.lock')
    if not notice.endswith(end_of(web_ui)):
        raise NoticeError(f'{module.notice.relative_to(ROOT)} is stale: its part for the web UI is not core/THIRD_PARTY_LICENSES')


def main(arguments: list[str]) -> int:
    match arguments:
        case []:
            act = write
        case ['--check']:
            act = check
        case _:
            print(__doc__, file=sys.stderr)
            return 1
    try:
        if act is write:
            version = output_of(['cargo', 'about', '--version']).split()[-1]
            if version != VERSION_OF_CARGO_ABOUT:
                raise NoticeError(f'cargo-about is {version}, the notices are written with {VERSION_OF_CARGO_ABOUT}')
        targets = targets_of_the_release(text_of(SETTINGS), text_of(PLATFORMS))
        web_ui = text_of(WEB_UI_NOTICE)
        for module in NATIVE_MODULES:
            act(module, targets, web_ui)
    except NoticeError as error:
        print(f'::error::{error}\nscripts/write_generated_files.sh writes the notices', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
