"""scripts/third_party_licences.py: the notices of the wheel and of the npm platform packages."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

REPOSITORY = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('third_party_licences', REPOSITORY / 'scripts/third_party_licences.py')
assert SPEC is not None and SPEC.loader is not None
notices = importlib.util.module_from_spec(SPEC)
sys.modules['third_party_licences'] = notices
SPEC.loader.exec_module(notices)

ONE = notices.Crate('one', '1.0.0')
TWO = notices.Crate('two', '2.0.0')
OURS = notices.Crate('perennial-core', '0.10.0')
BLANK = 'Copyright (c) <year> <copyright holders>\n\nthe conditions'
TARGETS = ('x86_64-unknown-linux-gnu',)
WEB_UI = 'react 19.2.7: MIT\n'


@pytest.fixture
def about(tmp_path: Path):
    """Makes an answer of cargo-about: one entry for each (licence, text, whether the text is of a file, crates)."""

    def made(*licences: tuple[str, str, bool, list[Any]]) -> str:
        def facts(crate: Any) -> dict[str, Any]:
            folder = tmp_path / 'registry' / f'{crate.name}-{crate.version}'
            folder.mkdir(parents=True, exist_ok=True)
            source = None if crate == OURS else 'registry+https://github.com/rust-lang/crates.io-index'
            manifest = str(folder / 'Cargo.toml')
            return {'name': crate.name, 'version': crate.version, 'source': source, 'manifest_path': manifest, 'authors': ['Ada <ada@example.com>']}

        return json.dumps({
            'licenses': [
                {
                    'id': licence,
                    'text': text,
                    'source_path': 'LICENSE' if of_a_file else None,
                    'used_by': [{'crate': facts(crate)} for crate in crates],
                }
                for licence, text, of_a_file, crates in licences
            ],
        })

    return made


@pytest.fixture
def module(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A module that holds the crate `one`, with a current notice."""
    monkeypatch.setattr(notices, 'ROOT', tmp_path)
    monkeypatch.setattr(notices, 'crates_in', lambda _module, _targets: {ONE})
    made = notices.NativeModule('package', tmp_path / 'Cargo.toml', (), tmp_path / 'THIRD_PARTY_LICENSES', 'the package')
    text = notices.LicenceText('MIT', notices.Origin.CRATE, 'the text', (ONE,))
    made.notice.write_text(notices.notice_of(made, (text,), WEB_UI), encoding='utf-8')
    return made


def test_equal_texts_stand_once_and_the_order_of_the_answer_does_not_count(about) -> None:
    first = ('MIT', 'same \r\n', True, [TWO])
    second = ('MIT', '\nsame', True, [ONE])
    third = ('ISC', 'other', True, [ONE])

    texts = notices.texts_of(about(first, second, third))

    assert texts == notices.texts_of(about(third, second, first))
    crate = notices.Origin.CRATE
    assert texts == (notices.LicenceText('ISC', crate, 'other', (ONE,)), notices.LicenceText('MIT', crate, 'same', (ONE, TWO)))


def test_a_crate_of_this_repository_is_not_in_the_notice(about) -> None:
    assert notices.texts_of(about(('MIT', 'ours', True, [OURS]))) == ()


def test_a_text_that_was_not_recognised_comes_from_the_files_of_the_crate(about, tmp_path: Path) -> None:
    answer = about(('MIT', BLANK, False, [ONE]))
    (tmp_path / 'registry/one-1.0.0/LICENSE.txt').write_text('Copyright (c) 2014 Grace\n', encoding='utf-8')

    (text,) = notices.texts_of(answer)

    assert (text.origin, text.text) == (notices.Origin.CRATE, 'Copyright (c) 2014 Grace')


def test_a_crate_without_a_file_has_the_standard_text_with_its_authors(about) -> None:
    (text,) = notices.texts_of(about(('MIT', BLANK, False, [ONE])))

    assert (text.origin, text.text) == (notices.Origin.STANDARD_TEXT, 'Copyright (c) Ada\n\nthe conditions')


def test_the_notice_file_of_a_crate_goes_along(about, tmp_path: Path) -> None:
    answer = about(('Apache-2.0', 'the licence', True, [ONE]))
    (tmp_path / 'registry/one-1.0.0/NOTICE').write_text('made by Grace\n', encoding='utf-8')

    assert notices.texts_of(answer)[0].text == 'the licence\n\nmade by Grace'


def test_a_blank_holder_that_stays_stops_the_program(about) -> None:
    with pytest.raises(notices.NoticeError, match='one 1.0.0: the MIT text has a blank copyright line'):
        notices.texts_of(about(('MIT', BLANK, True, [ONE])))


def test_a_current_notice_passes(module) -> None:
    notices.check(module, TARGETS, WEB_UI)


def test_another_crate_makes_the_notice_stale(module, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(notices, 'crates_in', lambda _module, _targets: {ONE, TWO})
    with pytest.raises(notices.NoticeError, match='its crates are not the crates of Cargo.lock'):
        notices.check(module, TARGETS, WEB_UI)


def test_another_package_of_the_web_ui_makes_the_notice_stale(module) -> None:
    with pytest.raises(notices.NoticeError, match='its part for the web UI'):
        notices.check(module, TARGETS, 'react 20.0.0: MIT\n')


def test_a_missing_notice_is_named(module) -> None:
    module.notice.unlink()
    with pytest.raises(notices.NoticeError, match='THIRD_PARTY_LICENSES is missing'):
        notices.check(module, TARGETS, WEB_UI)


def test_a_crate_without_a_text_stops_the_program_and_keeps_the_old_file(module, about, monkeypatch: pytest.MonkeyPatch) -> None:
    before = module.notice.read_bytes()
    monkeypatch.setattr(notices, 'crates_in', lambda _module, _targets: {ONE, TWO})
    answer = about(('MIT', 'the text', True, [ONE]))
    monkeypatch.setattr(notices, 'output_of', lambda _command: answer)
    with pytest.raises(notices.NoticeError, match="without a licence text.*'two'"):
        notices.write(module, TARGETS, WEB_UI)
    assert module.notice.read_bytes() == before


def test_a_tool_that_is_not_there_or_fails_is_named() -> None:
    with pytest.raises(notices.NoticeError, match='no-such-tool is not installed'):
        notices.output_of(['no-such-tool'])
    with pytest.raises(notices.NoticeError, match='ended with 3'):
        notices.output_of([sys.executable, '-c', 'raise SystemExit(3)'])


def test_the_settings_have_the_targets_of_the_release() -> None:
    platforms = notices.PLATFORMS.read_text(encoding='utf-8')
    settings = notices.SETTINGS.read_text(encoding='utf-8')

    assert notices.targets_of_the_release(settings, platforms)
    with pytest.raises(notices.NoticeError, match='has the targets'):
        notices.targets_of_the_release('targets = ["x86_64-unknown-linux-gnu"]', platforms)
