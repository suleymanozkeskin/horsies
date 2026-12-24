"""Unit tests for the check of cargo entry names in the source text, on small planted repositories."""

from __future__ import annotations

from pathlib import Path

import pytest

from faults.runner.cargo_names import RefusalCause, find_cargo_test
from faults.runner.model import CellKind, ClientKind, Err, ManifestEntry, Ok, RunnerKind

PACKAGE = """
[package]
name = "app"
[features]
web = []
[[test]]
name = "named"
path = "tests/other.rs"
[[test]]
name = "program"
harness = false
"""
TEST = '#[test]\nfn t() {}\n'


def _cause(
    root: Path,
    files: dict[str, str],
    test_path: str,
    *,
    crate: str = 'app',
    target: str = 'lib',
    features: tuple[str, ...] = (),
    manifest: str | None = None,
) -> RefusalCause | None:
    """Plant the package `app` with `files`, and give the cause of the refusal of one entry, or None if it is found."""
    planted = {'Cargo.toml': '[workspace]\nmembers = ["app"]\n', 'app/Cargo.toml': PACKAGE, **files}
    for name, text in planted.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(text, encoding='utf-8')
    entry = ManifestEntry(
        cell='g/c',
        guarantee='g',
        client=ClientKind.RUST,
        runner=RunnerKind.CARGO,
        id=f'{crate} --exact {test_path}',
        requires=(),
        kind=CellKind.LINK,
        cargo_features=features,
        cargo_target=target,
        cargo_manifest=manifest,
    )
    match find_cargo_test(root, entry):
        case Ok():
            return None
        case Err(error=refusal):
            return refusal.cause


@pytest.mark.parametrize(
    ('files', 'test_path'),
    [
        ({'app/src/lib.rs': TEST}, 't'),
        ({'app/src/lib.rs': '#[tokio::test(flavor = "multi_thread")]\n#[ignore]\n/// Text }\nasync fn t() {}'}, 't'),
        (
            {'app/src/lib.rs': 'mod x { mod a {} }\n#[cfg(test)]\nmod a {\n mod b {}\n #[test]\n fn t() {}\n}'},
            'a::t',
        ),
        ({'app/src/lib.rs': 'pub(crate) mod a;', 'app/src/a.rs': 'mod b;', 'app/src/a/b.rs': TEST}, 'a::b::t'),
        ({'app/src/lib.rs': 'mod a;', 'app/src/a/mod.rs': 'mod b;', 'app/src/a/b.rs': TEST}, 'a::b::t'),
        (
            {'app/src/lib.rs': '#[path = "x/y.rs"] mod a;', 'app/src/x/y.rs': 'mod b;', 'app/src/x/b.rs': TEST},
            'a::b::t',
        ),
        ({'app/src/lib.rs': 'scenario_per_mode!(flow, [\n    Shared => t,\n    Isolated => u,\n]);'}, 't'),
    ],
    ids=['function', 'tokio with arguments', 'inline', 'name.rs', 'mod.rs', 'path', 'macro'],
)
def test_a_named_test_is_found(tmp_path: Path, files: dict[str, str], test_path: str) -> None:
    assert _cause(tmp_path, files, test_path) is None


def test_a_target_is_found_by_its_file_or_its_path(tmp_path: Path) -> None:
    files = {'app/tests/flow.rs': TEST, 'app/tests/other.rs': TEST}
    assert _cause(tmp_path, files, 't', target='flow', features=('web',)) is None
    assert _cause(tmp_path, files, 't', target='named') is None


def test_a_crate_outside_the_workspace_is_found_by_its_manifest(tmp_path: Path) -> None:
    files = {'out/Cargo.toml': '[package]\nname = "out"\n', 'out/tests/flow.rs': TEST}
    assert _cause(tmp_path, files, 't', crate='out', target='flow', manifest='out/Cargo.toml') is None
    assert _cause(tmp_path, files, 't', target='flow', manifest='out/Cargo.toml') is RefusalCause.CRATE_MISSING


def test_a_missing_part_of_the_package_is_refused(tmp_path: Path) -> None:
    files = {'app/src/lib.rs': TEST, 'app/tests/program.rs': TEST}
    assert _cause(tmp_path, files, 't', crate='gone') is RefusalCause.CRATE_MISSING
    assert _cause(tmp_path, files, 't', manifest='gone/Cargo.toml') is RefusalCause.CRATE_MISSING
    assert _cause(tmp_path, files, 't', features=('gone',)) is RefusalCause.FEATURE_MISSING
    assert _cause(tmp_path, files, 't', target='gone') is RefusalCause.TARGET_MISSING
    assert _cause(tmp_path, files, 't', target='program') is RefusalCause.TARGET_WITHOUT_HARNESS


@pytest.mark.parametrize(
    ('source', 'test_path', 'cause'),
    [
        ('// mod a;', 'a::t', RefusalCause.MODULE_MISSING),
        ('mod b { mod a { #[test] fn t() {} } }', 'a::t', RefusalCause.MODULE_MISSING),
        ('mod a;', 'a::t', RefusalCause.MODULE_FILE_MISSING),
        ('#[path = "gone.rs"]\nmod a;', 'a::t', RefusalCause.MODULE_FILE_MISSING),
        ('/* fn t() {} */ mod a { #[test] fn t() {} }', 't', RefusalCause.FUNCTION_MISSING),
        ('mod a { fn u() {} }\n#[test] fn t() {}', 'a::t', RefusalCause.FUNCTION_MISSING),
        ('other_macro!(flow, [Shared => t]);', 't', RefusalCause.FUNCTION_MISSING),
        ('#[test]\nfn u() {}\n#[inline]\nfn t() {}', 't', RefusalCause.NOT_A_TEST),
    ],
)
def test_a_name_that_is_no_test_is_refused(tmp_path: Path, source: str, test_path: str, cause: RefusalCause) -> None:
    assert _cause(tmp_path, {'app/src/lib.rs': source}, test_path) is cause
