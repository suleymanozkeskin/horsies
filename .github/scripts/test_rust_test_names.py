"""The names of Rust tests that the reader finds in the source of a crate."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from rust_test_names import CrateTests, Match, read_crate


def read(folder: Path, files: dict[str, str]) -> CrateTests:
    for name, text in files.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding='utf-8')
    return read_crate(folder / 'lib.rs')


@pytest.mark.parametrize(
    ('files', 'names'),
    [
        pytest.param({'lib.rs': '#[test]\nfn a() {}'}, {'a'}, id='in the root file'),
        pytest.param({'lib.rs': 'mod x { mod y { #[test] fn a() {} } #[test] fn b() {} }'}, {'x::y::a', 'x::b'}, id='in blocks'),
        pytest.param({'lib.rs': 'mod x;', 'x.rs': 'mod y;', 'x/y.rs': '#[test] fn a() {}'}, {'x::y::a'}, id='in files'),
        pytest.param({'lib.rs': 'mod x;', 'x/mod.rs': 'mod y;', 'x/y.rs': '#[test] fn a() {}'}, {'x::y::a'}, id='below mod.rs'),
        pytest.param({'lib.rs': 'mod x { mod y; }', 'x/y.rs': '#[test] fn a() {}'}, {'x::y::a'}, id='a file of a block'),
        pytest.param(
            {'lib.rs': 'mod x;', 'x.rs': '#[path = "x_tests.rs"]\nmod tests;', 'x_tests.rs': '#[test] fn a() {}'},
            {'x::tests::a'}, id='a file with a path of its own',
        ),
        pytest.param({'lib.rs': '#[tokio::test(flavor = "multi_thread")]\nasync fn a() {}'}, {'a'}, id='an async test'),
        pytest.param({'lib.rs': '#[test]\n#[should_panic(expected = "]")]\nfn a() {}'}, {'a'}, id='a bracket in an attribute'),
        pytest.param({'lib.rs': '#[cfg(test)]\nfn a() {}\nfn b() {}'}, set[str](), id='no test'),
        pytest.param({'lib.rs': '// #[test] fn a() {}\n/* /* */ #[test] fn b() {} */'}, set[str](), id='in comments'),
        pytest.param({'lib.rs': 'const T: &str = "#[test] fn a() {}"; const R: &str = r#"} " #[test] fn b() {}"#;'}, set[str](), id='in texts'),
        pytest.param({'lib.rs': "mod x { fn f<'a>(c: &'a char) { let _ = '{'; } }\n#[test] fn a() {}"}, {'a'}, id='a bracket as a character'),
    ],
)
def test_the_name_of_a_test_is_its_module_and_its_function(tmp_path: Path, files: dict[str, str], names: set[str]) -> None:
    tests = read(tmp_path, files)
    assert tests.run == names
    assert tests.ignored == set()
    assert (tests.calls_that_make_tests, tests.unread_modules) == ((), ())


def test_an_ignored_test_does_not_run(tmp_path: Path) -> None:
    tests = read(tmp_path, {'lib.rs': '#[test]\n#[ignore = "writes a file"]\nfn a() {}'})
    assert (tests.run, tests.ignored) == (frozenset(), {'a'})
    assert tests.match('a') is Match.ONLY_IGNORED


def test_a_filter_is_a_part_of_a_name(tmp_path: Path) -> None:
    tests = read(tmp_path, {'lib.rs': 'mod signals { #[test] fn a_late_signal() {} }'})
    assert [tests.match(part) for part in ('signals::', 'nals::a_la', 'late', 'signals::late')] == [Match.RUNS] * 3 + [Match.NO_TEST]


MACRO = 'macro_rules! cases { ($name:ident, $text:expr) => { #[test] fn $name() { check($text); } }; }\n'


def test_a_test_of_a_macro_is_undecided_and_another_name_is_no_test(tmp_path: Path) -> None:
    tests = read(tmp_path, {'lib.rs': MACRO + 'mod x { cases!(an_empty_text, ""); }'})
    assert tests.run == set()
    assert [tests.match(part) for part in ('x::an_empty', 'x::', 'x::a_full_text', 'y::an_empty_text')] == [
        Match.UNDECIDED, Match.UNDECIDED, Match.NO_TEST, Match.NO_TEST,
    ]


def test_a_macro_with_no_test_makes_no_test(tmp_path: Path) -> None:
    tests = read(tmp_path, {'lib.rs': 'macro_rules! list { ($n:ident) => { const $n: u8 = 1; }; }\nlist!(A);'})
    assert tests.match('A') is Match.NO_TEST


@pytest.mark.parametrize(
    'text',
    [
        pytest.param('mod made_by_a_build;', id='a module with no file'),
        pytest.param('macro_rules! m { ($n:ident) => { mod $n { #[test] fn a() {} } }; }\nm!(x);', id='a module of a macro'),
    ],
)
def test_a_module_that_is_not_in_the_source_leaves_each_name_undecided(tmp_path: Path, text: str) -> None:
    assert read(tmp_path, {'lib.rs': text}).match('any::name') is Match.UNDECIDED


def test_a_module_that_holds_itself_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match='holds itself'):
        read(tmp_path, {'lib.rs': 'mod x;', 'x.rs': '#[path = "x.rs"]\nmod x;'})
