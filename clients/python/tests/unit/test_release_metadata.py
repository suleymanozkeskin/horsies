"""The release metadata check: every version of the packages in the source is the one version of `pyproject.toml`.

The sources: `pyproject.toml` (Python), the `[workspace.package]` table of the root `Cargo.toml` (the published
crates), `package.json` (the npm packages). Every other place that states a version is compared with them.
"""

from __future__ import annotations

import json
import pathlib
import re
import tomllib
from typing import cast

_REPO = pathlib.Path(__file__).resolve().parents[4]
# The crates of the core, from the list that the scripts of the repository read.
_CORE_CRATES = tuple(
    (str(crate['package']), str(crate['folder']))
    for crate in tomllib.loads((_REPO / 'core/tests/fixtures/crates.toml').read_text(encoding='utf-8'))['crate']
)
_PUBLISHED_CRATE_MANIFESTS = (
    *(f'{folder}/Cargo.toml' for _package, folder in _CORE_CRATES),
    'core/derive/Cargo.toml',
    'core/check-rules/Cargo.toml',
    'clients/rust/perennial/Cargo.toml',
    'clients/rust/macros/Cargo.toml',
)
_ENDORSED_CRATES = (
    *(package for package, _folder in _CORE_CRATES),
    'perennial-engine',
    'perennial-core-derive',
    'perennial-derive',
    'perennial-check-rules',
)
_NPM_MANIFESTS = ('clients/typescript/perennial/package.json', 'clients/typescript/eslint-plugin/package.json')
_CARGO_VERSION_FIELD = re.compile(r'^version = "([^"]+)"$', re.MULTILINE)
# A test crate that is not of the release has this version of its own. Every other version must be the one of the release.
_OWN_VERSION = re.compile(r'0\.1\.0(-alpha\.\d+)?')
_LOCK_ENTRY = re.compile(r'^name = "([^"]+)"\nversion = "([^"]+)"$', re.MULTILINE)


def _text(relative: str) -> str:
    return (_REPO / relative).read_text(encoding='utf-8')


def _toml(relative: str) -> dict[str, object]:  # SAFETY: a TOML table: text keys, values of the types that the callers check
    return tomllib.loads(_text(relative))


# SAFETY: `value` is a parsed TOML value; a table is a dict with text keys whose values the callers narrow
def _table(value: object) -> dict[str, object]:
    assert isinstance(value, dict), value
    # SAFETY: the value is a parsed TOML table, a dict with text keys
    return cast('dict[str, object]', value)


def _expected() -> str:
    project = _table(_toml('clients/python/pyproject.toml')['project'])
    version = project['version']
    assert isinstance(version, str) and re.fullmatch(r'\d+\.\d+\.\d+', version), version
    return version


def _disagreements() -> list[str]:
    expected = _expected()
    found: dict[str, str] = {}

    workspace = _table(_toml('Cargo.toml')['workspace'])
    found['Cargo.toml [workspace.package]'] = str(_table(workspace['package'])['version'])
    for manifest in _PUBLISHED_CRATE_MANIFESTS:
        package = _table(_toml(manifest)['package'])
        if package['version'] != {'workspace': True}:
            found[manifest] = str(package['version'])
    for manifest in _PUBLISHED_CRATE_MANIFESTS:
        for dependency, wanted in _table(_toml(manifest).get('dependencies', {})).items():
            if dependency in _ENDORSED_CRATES:
                found[f'{manifest} dependency {dependency}'] = str(_table(wanted)['version'])
    for manifest in sorted((_REPO / 'clients/rust/tests').glob('*/Cargo.toml')):
        relative = str(manifest.relative_to(_REPO))
        if (match := _CARGO_VERSION_FIELD.search(manifest.read_text(encoding='utf-8'))) and not _OWN_VERSION.fullmatch(match[1]):
            found[relative] = match[1]
    found['tools/contract-check/Cargo.toml'] = _CARGO_VERSION_FIELD.search(_text('tools/contract-check/Cargo.toml'))[1]  # pyright: ignore[reportOptionalSubscript]  # SAFETY: the regular expression matches the version line of the file; the assertion of the test reads the match
    lock_files = ['Cargo.lock', *(str(p.relative_to(_REPO)) for p in sorted((_REPO / 'clients/rust/tests').glob('*/Cargo.lock')))]
    for lock in lock_files:
        for name, version in _LOCK_ENTRY.findall(_text(lock)):
            if name in _ENDORSED_CRATES:
                found[f'{lock} entry {name}'] = version

    found['clients/python/perennial/__init__.py __version__'] = re.search(
        r"^__version__ = '([^']+)'$", _text('clients/python/perennial/__init__.py'), re.MULTILINE
    )[1]  # pyright: ignore[reportOptionalSubscript]  # SAFETY: the regular expression matches the version line of the file; the assertion of the test reads the match
    uv_entries = dict(_LOCK_ENTRY.findall(_text('clients/python/uv.lock')))
    found['clients/python/uv.lock entry perennial-engine'] = uv_entries['perennial-engine']

    for manifest in _NPM_MANIFESTS:
        found[manifest] = json.loads(_text(manifest))['version']
    found['clients/typescript/perennial/src/_catalog/package_version.ts'] = re.search(
        r'PACKAGE_VERSION = "([^"]+)";', _text('clients/typescript/perennial/src/_catalog/package_version.ts')
    )[1]  # pyright: ignore[reportOptionalSubscript]  # SAFETY: the regular expression matches the version line of the file; the assertion of the test reads the match
    bun_lock = _text('clients/typescript/bun.lock')
    for workspace_name in ('eslint-plugin-perennial', 'perennial-engine'):
        match = re.search(r'"name": "' + re.escape(workspace_name) + r'",\n\s+"version": "([^"]+)"', bun_lock)
        assert match is not None, f'bun.lock has no version of the workspace {workspace_name}'
        found[f'clients/typescript/bun.lock workspace {workspace_name}'] = match[1]

    return [f'{place}: {version} (expected {expected})' for place, version in found.items() if version != expected]


def test_every_version_in_the_source_is_the_version_of_pyproject() -> None:
    """A version field or text that differs from `pyproject.toml` is listed with its place."""
    assert _disagreements() == []
