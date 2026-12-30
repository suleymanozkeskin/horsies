"""A move of a core module writes its new path at each place that names it, and refuses what it cannot do."""

from __future__ import annotations

import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPOSITORY / 'scripts'))

import move_core_module as tool  # noqa: E402

LIBRARY = """\
extern crate self as perennial_core;
pub mod host;
pub(crate) mod store;
pub(crate) mod worker;
pub(crate) use crate::store::rows::Row;
"""
STORE = """\
/// The rows of the store.
#[allow(dead_code)]
pub(crate) mod rows;
pub(crate) mod keys;
"""
ROWS = """\
use super::keys::Key;
pub struct Row(Key);
pub(crate) struct Cell;
impl Row {
    fn cell(self) -> crate::store::rows::Cell { self::Cell }
}
const SQL: &str = include_str!("rows/read.sql");
mod wide;
#[cfg(test)]
mod tests {
    use super::*;
    use super::super::keys::Key;
}
"""
WORKER = """\
use crate::store::{
    keys::Key,
    rows::{self, Cell as Part, Row},
};
/// Reads [`crate::store::rows::Row`].
fn read(row: rows::Row) -> crate::Row { row.crate_name() }
"""
CRATES = """\
[[crate]]
package = "perennial-core"
folder = "core"
test_features = []
[[crate]]
package = "perennial-core-lower"
folder = "core/lower"
test_features = []
"""
CHECKS = """\
[[check]]
id = "a-row-has-a-key"
file = "core/src/store/rows.rs"
find = "pub struct Row(Key);"
command = 'cargo test -p perennial-core --lib -- store::rows::tests::a_row_has_a_key --exact'
"""


def _write(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    _write(
        tmp_path,
        {
            'core/Cargo.toml': '[package]\nname = "perennial-core"\n',
            'core/src/lib.rs': LIBRARY,
            'core/src/host.rs': 'pub fn run() {}\n',
            'core/src/store/mod.rs': STORE,
            'core/src/store/keys.rs': 'pub struct Key;\n',
            'core/src/store/rows.rs': ROWS,
            'core/src/store/rows/wide.rs': 'use super::Row;\nuse super::super::keys::Key;\n',
            'core/src/store/rows/read.sql': 'SELECT 1',
            'core/src/worker.rs': WORKER,
            'core/lower/Cargo.toml': '[package]\nname = "perennial-core-lower"\n[features]\nmetrics-endpoint = []\n',
            'core/lower/src/lib.rs': '//! The lower crate.\n',
            'core/tests/scan.rs': 'const FILE: &str = "store/rows.rs";\n',
            'ci/revert-checks.toml': CHECKS,
            'ci/test-map.toml': 'paths = ["core/src/store/rows/**"]\nother = ["core/src/store/**"]\n',
            'docs.md': 'See `core/src/store/rows.rs:3` and core/src/store/rows/wide.rs.\n',
            tool.CRATE_LIST: CRATES,
            tool.LAYER_FILE: '# layers\n[modules]\n"store" = "store"\n"store::rows" = "model"\n"worker" = "worker"\n',
            tool.KNOWN_USES_FILE: 'model store::rows -> store store::keys::Key\n',
        },
    )
    return tmp_path


def _move(root: Path, *moves: str) -> list[str]:
    """Writes the moves; gives the notes as texts."""
    world = tool.read_world(root)
    read = tool.read_moves(moves, world)
    assert isinstance(read, tool.Moves), read
    files = [path.relative_to(root).as_posix() for path in sorted(root.rglob('*')) if path.is_file()]
    change = tool.change_of(root, world, read, files)
    tool.write_change(root, change)
    return [str(note) for note in change.notes]


def _text(root: Path, name: str) -> str:
    return (root / name).read_text(encoding='utf-8')


def test_a_move_in_the_crate_takes_the_file_and_its_folder(repository: Path) -> None:
    _move(repository, 'store::rows=rows')
    assert not (repository / 'core/src/store/rows.rs').exists()
    assert not (repository / 'core/src/store/rows').exists()
    assert _text(repository, 'core/src/rows/read.sql') == 'SELECT 1'
    assert _text(repository, 'core/src/store/mod.rs').strip() == 'pub(crate) mod keys;'
    declared = '/// The rows of the store.\n#[allow(dead_code)]\npub(crate) mod rows;'
    assert declared in _text(repository, 'core/src/lib.rs')


def test_the_moved_file_names_what_stayed_by_its_full_path_and_keeps_what_is_still_right(repository: Path) -> None:
    _move(repository, 'store::rows=rows')
    rows = _text(repository, 'core/src/rows.rs')
    assert 'use crate::store::keys::Key;\npub struct Row' in rows
    assert '-> crate::rows::Cell { self::Cell }' in rows
    assert '    use super::*;\n    use crate::store::keys::Key;\n' in rows
    assert 'include_str!("rows/read.sql")' in rows
    assert _text(repository, 'core/src/rows/wide.rs') == 'use super::Row;\nuse crate::store::keys::Key;\n'


def test_a_use_item_is_divided_by_the_places_of_its_leaves(repository: Path) -> None:
    _move(repository, 'store::rows=rows')
    worker = _text(repository, 'core/src/worker.rs')
    assert worker.startswith('use crate::store::keys::Key;\nuse crate::rows;\nuse crate::rows::{Cell as Part, Row};\n')
    assert '/// Reads [`crate::rows::Row`].' in worker
    assert '-> crate::Row { row.crate_name() }' in worker


def test_a_new_name_of_a_module_keeps_the_name_that_its_users_write(repository: Path) -> None:
    _move(repository, 'store::rows=store::lines')
    assert 'use crate::store::lines as rows;' in _text(repository, 'core/src/worker.rs')


def test_a_move_to_another_crate_writes_the_crate_name(repository: Path) -> None:
    notes = _move(repository, 'store=perennial-core-lower:store')
    assert 'pub mod store;' in _text(repository, 'core/lower/src/lib.rs')
    assert 'mod store;' not in _text(repository, 'core/src/lib.rs')
    assert 'use perennial_core_lower::store::rows::{Cell as Part, Row};' in _text(repository, 'core/src/worker.rs')
    assert '-> crate::store::rows::Cell' in _text(repository, 'core/lower/src/store/rows.rs')
    # A scan reads each crate of the list, so the path from the source folder still names the file.
    assert _text(repository, 'core/tests/scan.rs') == 'const FILE: &str = "store/rows.rs";\n'
    assert not any('no scan reads it' in note for note in notes)


def test_a_file_that_leaves_the_crates_of_the_scans_is_noted(repository: Path) -> None:
    _write(repository, {tool.CRATE_LIST: CRATES.partition('[[crate]]\npackage = "perennial-core-lower"')[0]})
    notes = _move(repository, 'store=perennial-core-lower:store')
    assert any('does not name perennial-core-lower: no scan reads it' in note for note in notes)


@pytest.mark.parametrize(
    ('features', 'left', 'noted'),
    [
        ('web,metrics-endpoint', ' --features metrics-endpoint', 'has no feature web,'),
        ('web', '', 'has no feature web,'),
        ('metrics-endpoint', ' --features metrics-endpoint', None),
    ],
)
def test_a_command_keeps_the_features_that_its_new_crate_has(repository: Path, features: str, left: str, noted: str | None) -> None:
    _write(repository, {'ci/test-map.toml': f'command = "cargo test -p perennial-core --features {features} --lib store::rows::"\n'})
    notes = _move(repository, 'store::rows=perennial-core-lower:rows')
    assert _text(repository, 'ci/test-map.toml') == f'command = "cargo test -p perennial-core-lower{left} --lib rows::"\n'
    assert any('has no feature' in note for note in notes) == (noted is not None)
    assert noted is None or any(noted in note for note in notes)


def test_a_path_directly_after_a_keyword_follows_too(repository: Path) -> None:
    derive = 'fn made() { quote! { <T as ::perennial_core::host::Runs>::run(match crate::host::run() {}) } }\n'
    _write(repository, {'core/src/worker.rs': derive})
    _move(repository, 'host=perennial-core-lower:host')
    written = _text(repository, 'core/src/worker.rs')
    assert '<T as ::perennial_core_lower::host::Runs>::run(match perennial_core_lower::host::run() {})' in written


def test_a_path_directly_after_a_range_mark_follows_too(repository: Path) -> None:
    source = 'fn made() { for _ in 0..crate::host::LIMIT { run(Host { a: 1, ..crate::host::Host::new() }) } }\n'
    _write(repository, {'core/src/worker.rs': source})
    _move(repository, 'host=perennial-core-lower:host')
    written = _text(repository, 'core/src/worker.rs')
    assert '0..perennial_core_lower::host::LIMIT { run(Host { a: 1, ..perennial_core_lower::host::Host::new() })' in written


def test_a_public_module_stays_public_at_its_old_place(repository: Path) -> None:
    _move(repository, 'host=perennial-core-lower:host')
    assert 'pub use perennial_core_lower::host;' in _text(repository, 'core/src/lib.rs')


def test_a_moved_file_that_names_its_old_crate_is_noted(repository: Path) -> None:
    notes = _move(repository, 'worker=perennial-core-lower:worker')
    assert any('names perennial_core::store::keys::Key, which stays in the crate that this file leaves' in note for note in notes)
    # A name of the old crate root does not exist in the new one, so its definition stands there.
    assert '-> perennial_core::store::rows::Row' in _text(repository, 'core/lower/src/worker.rs')


def test_the_paths_and_commands_of_the_repository_follow(repository: Path) -> None:
    notes = _move(repository, 'store::rows=perennial-core-lower:rows')
    checks = _text(repository, 'ci/revert-checks.toml')
    assert 'file = "core/lower/src/rows.rs"' in checks
    assert '-p perennial-core-lower --lib -- rows::tests::a_row_has_a_key --exact' in checks
    assert _text(repository, 'ci/test-map.toml') == 'paths = ["core/lower/src/rows/**"]\nother = ["core/src/store/**"]\n'
    assert any('core/src/store/** has lost core/src/store/rows' in note for note in notes)
    assert _text(repository, 'docs.md') == 'See `core/lower/src/rows.rs:3` and core/lower/src/rows/wide.rs.\n'


def test_the_id_of_a_unit_test_in_the_fault_manifest_follows(repository: Path) -> None:
    def entry(test: str, target: str) -> str:
        return f'[[entry]]\nrunner = "cargo"\nid = "{test}"\ncargo_target = "{target}"\nnote = "a note"\n\n'

    moved, stays = 'perennial-core --exact store::rows::tests::a_row_has_a_key', 'perennial-core --exact worker::tests::a'
    _write(repository, {'faults/manifest.toml': entry(moved, 'lib') + entry(stays, 'lib') + entry(moved, 'store_scan')})
    _move(repository, 'store::rows=perennial-core-lower:rows')
    new = 'perennial-core-lower --exact rows::tests::a_row_has_a_key'
    # The last entry names a test of tests/store_scan.rs, and its module `store` is not the one of the library.
    assert _text(repository, 'faults/manifest.toml') == entry(new, 'lib') + entry(stays, 'lib') + entry(moved, 'store_scan')


def test_the_layer_files_follow_a_move_and_drop_what_leaves_the_crate(repository: Path) -> None:
    _move(repository, 'store::rows=rows')
    assert '"rows" = "model"\n' in _text(repository, tool.LAYER_FILE)
    assert _text(repository, tool.KNOWN_USES_FILE) == 'model rows -> store store::keys::Key\n'
    _move(repository, 'rows=perennial-core-lower:rows')
    assert 'rows' not in _text(repository, tool.LAYER_FILE)
    assert _text(repository, tool.KNOWN_USES_FILE) == ''


def test_a_revert_check_whose_text_changed_is_noted(repository: Path) -> None:
    changed = CHECKS.replace('pub struct Row(Key);', 'fn cell(self) -> crate::store::rows::Cell')
    _write(repository, {'ci/revert-checks.toml': changed})
    notes = _move(repository, 'store::rows=rows')
    assert any('the text of a-row-has-a-key stands 0 times in core/src/rows.rs' in note for note in notes)


def test_a_command_with_tests_of_two_crates_is_noted_and_stays(repository: Path) -> None:
    command = "command = 'cargo test -p perennial-core-worker --lib -- store::rows::tests::a worker::tests::b'\n"
    _write(repository, {'ci/test-map.toml': command})
    notes = _move(repository, 'store=perennial-core-lower:store')
    assert _text(repository, 'ci/test-map.toml') == command
    assert any('are now in perennial-core, perennial-core-lower' in note for note in notes)


@pytest.mark.parametrize(
    ('move', 'cause'),
    [
        ('store::rows', tool.Cause.NOT_A_MOVE),
        ('store::rows=other-crate:rows', tool.Cause.NO_SUCH_CRATE),
        ('store::none=rows', tool.Cause.NO_SUCH_MODULE),
        ('store::rows::tests=tests', tool.Cause.NO_FILE_OF_ITS_OWN),
        ('store::placed=placed', tool.Cause.HAS_A_PATH_ATTRIBUTE),
        ('store::rows=none::rows', tool.Cause.NO_PARENT),
        ('store::rows=worker', tool.Cause.PLACE_TAKEN),
    ],
)
def test_a_move_that_cannot_be_done_is_refused(repository: Path, move: str, cause: tool.Cause) -> None:
    _write(repository, {'core/src/store/mod.rs': f'{STORE}#[path = "far.rs"]\nmod placed;\n', 'core/src/store/far.rs': ''})
    refused = tool.read_moves([move], tool.read_world(repository))
    assert isinstance(refused, tool.Refused)
    assert refused.cause is cause


def test_the_lexer_leaves_comments_and_texts_out() -> None:
    source = 'a /* b /* c */ d */ "e // f" r#"g"h"# \'i\' \'life j // k'
    assert [token.text for token in tool.lex(source).tokens] == ['a', '"e // f"', 'r#"g"h"#', "'i'", "'life", 'j']


def test_a_glob_is_one_leaf_with_or_without_braces() -> None:
    def leaves(source: str) -> list[tuple[tuple[str, ...], str]]:
        return [(leaf.path, leaf.name) for leaf in tool.use_leaves(tool.lex(source).tokens, 1)[0]]

    assert leaves('use super::*;') == [(('super',), '*')]
    assert leaves('use super::{one, *};') == [(('super', 'one'), 'one'), (('super',), '*')]
    assert leaves('use a::{b::*, c};') == [(('a', 'b'), '*'), (('a', 'c'), 'c')]


def test_every_source_file_of_the_core_is_a_file_of_the_world() -> None:
    """A module that the reader misses would keep its old paths."""
    world = tool.read_world(REPOSITORY)
    unread = {
        path.relative_to(REPOSITORY).as_posix() for crate in tomllib.loads((REPOSITORY / tool.CRATE_LIST).read_text(encoding='utf-8'))['crate']
        for path in (REPOSITORY / crate['folder'] / 'src').rglob('*.rs')
    } - world.sources.keys()
    assert not unread, 'no `mod` line names these files, so no compiler reads them'


def test_each_program_writes_a_source_path_of_the_core_in_one_text() -> None:
    """The tool writes the new place of `core/db/src/db/pool.rs`. It does not see a path that a program joins from its parts."""
    joined = r"""['"]core['"] *(/|,) *['"]src['"]"""
    found = subprocess.run(
        ['git', 'grep', '-lE', joined, '--', '*.py', '*.mjs', '*.ts', ':!.github/scripts/test_move_core_module.py'],
        cwd=REPOSITORY, capture_output=True, text=True, check=False,
    )
    # 1: git found no such line.
    assert (found.returncode, found.stdout) == (1, '')
