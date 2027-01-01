"""Unit tests for the extractor and the line mapping of the docs pyright check.

Each marker outcome and each error of ``read_blocks`` has one test, and the
file layout of a page and the page line of a finding have one each.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal, assert_never

import pytest

from tests.docs_examples import check as docs_check
from tests.docs_examples.check import Finding, PyrightNotRun, page_line_of, pyright_config
from tests.docs_examples.extract import (
    DOC_ROOTS,
    Block,
    BlockMode,
    Err,
    ExtractError,
    MarkerWithoutPythonFence,
    MissingDocRoot,
    NoBlocksFound,
    NoPagesFound,
    Ok,
    SkipWithoutKind,
    SkipWithoutReason,
    UnclosedFence,
    UnknownMarker,
    UnparsableBlock,
    describe_error,
    extract_all,
    read_blocks,
    render_page_files,
)

PAGE = Path('docs/page.md')
MDX_PAGE = Path('docs/page.mdx')


def _blocks(text: str, page: Path = PAGE) -> tuple[Block, ...]:
    match read_blocks(page, text):
        case Ok(blocks):
            return blocks
        case Err(errors):
            raise AssertionError(f'unexpected errors: {errors}')


def _errors(text: str, page: Path = PAGE) -> tuple[ExtractError, ...]:
    match read_blocks(page, text):
        case Err(errors):
            return errors
        case Ok(blocks):
            raise AssertionError(f'expected errors, got blocks: {blocks}')


class TestReadBlocks:
    def test_unmarked_block_is_chained(self) -> None:
        [block] = _blocks('text\n\n```python\nx = 1\n```\n')
        assert (block.mode, block.line, block.code, block.title) == (BlockMode.CHAINED, 3, 'x = 1', None)

    @pytest.mark.parametrize('language', ['python', 'bash'])
    def test_fence_without_a_closing_fence_is_an_error(self, language: str) -> None:
        [error] = _errors(f'text\n\n```{language}\nx = 1\n')
        assert error == UnclosedFence(page=PAGE, line=3)
        assert describe_error(error) == 'docs/page.md:3: the fence has no closing fence'

    def test_alone_marker(self) -> None:
        [block] = _blocks('<!-- check: alone -->\n```python\nx = 1\n```\n')
        assert block.mode is BlockMode.ALONE

    def test_run_marker_with_a_name_is_chained(self) -> None:
        [block] = _blocks('<!-- check: run run_example -->\n```python\nx = 1\n```\n')
        assert block.mode is BlockMode.CHAINED

    def test_run_marker_without_a_name_is_unknown(self) -> None:
        [error] = _errors('<!-- check: run -->\n```python\nx = 1\n```\n')
        assert isinstance(error, UnknownMarker)

    @pytest.mark.parametrize(
        ('kind', 'mode'),
        [
            ('elided', BlockMode.SKIP_ELIDED),
            ('partial', BlockMode.SKIP_PARTIAL),
            ('defect', BlockMode.SKIP_DEFECT),
        ],
    )
    def test_skip_marker_kinds(self, kind: str, mode: BlockMode) -> None:
        [block] = _blocks(f'<!-- check: skip {kind} -- the reason -->\n```python\nx = (\n```\n')
        assert block.mode is mode

    def test_mdx_marker_form(self) -> None:
        [block] = _blocks('{/* check: alone */}\n```python\nx = 1\n```\n', MDX_PAGE)
        assert block.mode is BlockMode.ALONE

    def test_title_of_the_fence_is_the_file_title(self) -> None:
        blocks = _blocks('```python title="tasks.py"\nx = 1\n```\n\n```py\ny = 2\n```\n')
        assert [block.title for block in blocks] == ['tasks.py', None]

    def test_other_languages_are_not_read(self) -> None:
        assert _blocks('```bash\nls\n```\n```text\nx\n```\n') == ()

    def test_fence_in_a_list_item_loses_its_indent(self) -> None:
        [block] = _blocks('1. Step:\n\n   ```python\n   x = 1\n   ```\n')
        assert block.code == 'x = 1'

    def test_unknown_marker(self) -> None:
        [error] = _errors('<!-- check: bogus -->\n```python\nx = 1\n```\n')
        assert isinstance(error, UnknownMarker)

    def test_skip_without_kind(self) -> None:
        [error] = _errors('<!-- check: skip -- why -->\n```python\nx = 1\n```\n')
        assert isinstance(error, SkipWithoutKind)

    def test_skip_without_reason(self) -> None:
        [error] = _errors('<!-- check: skip elided -->\n```python\nx = 1\n```\n')
        assert isinstance(error, SkipWithoutReason)

    def test_skip_with_unknown_kind(self) -> None:
        [error] = _errors('<!-- check: skip later -- why -->\n```python\nx = 1\n```\n')
        assert isinstance(error, UnknownMarker)

    def test_marker_without_python_fence(self) -> None:
        [error] = _errors('<!-- check: alone -->\n```bash\nls\n```\n')
        assert isinstance(error, MarkerWithoutPythonFence)
        [error] = _errors('<!-- check: alone -->\n')
        assert isinstance(error, MarkerWithoutPythonFence)

    def test_unparsable_block_is_reported_with_its_line(self) -> None:
        [error] = _errors('```python\nx = (\n```\n')
        assert isinstance(error, UnparsableBlock)
        assert error.line == 1

    def test_unparsable_block_with_a_skip_is_not_an_error(self) -> None:
        assert len(_blocks('<!-- check: skip elided -- a fragment -->\n```python\nx = (\n```\n')) == 1

    def test_every_error_names_its_page_and_line(self) -> None:
        [error] = _errors('<!-- check: bogus -->\n```python\nx = 1\n```\n')
        assert describe_error(error).startswith('docs/page.md:1: ')


class TestRenderPageFiles:
    def test_untitled_chained_blocks_share_one_file_in_page_order(self) -> None:
        files = render_page_files(_blocks('```python\nx = 1\n```\n\n```python\ny = x\n```\n'))
        assert list(files) == ['chain.py']
        assert files['chain.py'].index('x = 1') < files['chain.py'].index('y = x')

    def test_titled_blocks_go_to_their_titles(self) -> None:
        files = render_page_files(
            _blocks(
                '```python title="tasks.py"\nx = 1\n```\n\n```python title="app.py"\nfrom tasks import x\n```\n'
            )
        )
        assert sorted(files) == ['app.py', 'tasks.py']

    def test_alone_block_has_its_own_file_and_skipped_block_has_none(self) -> None:
        text = (
            '<!-- check: alone -->\n```python\nx = 1\n```\n\n'
            '<!-- check: skip partial -- no context -->\n```python\ny\n```\n'
        )
        assert list(render_page_files(_blocks(text))) == ['alone_line2.py']

    def test_untitled_block_with_top_level_await_is_wrapped(self) -> None:
        files = render_page_files(_blocks('```python\nawait go()\n```\n'))
        assert files['chain.py'].startswith('async def _example() -> None:\n')

    def test_titled_block_is_not_wrapped(self) -> None:
        files = render_page_files(_blocks('```python title="p.py"\nimport asyncio\nasyncio.run(go())\n```\n'))
        assert 'async def _example' not in files['p.py']


class TestPageLineOf:
    def test_file_line_maps_to_the_line_of_its_block_on_the_page(self) -> None:
        files = render_page_files(_blocks('text\n\n```python\nx = 1\ny = 2\n```\n\n```python\nz = 3\n```\n'))
        lines = files['chain.py'].split('\n')
        # file line 1 is the source comment of the first block (fence line 3)
        assert page_line_of(lines, 2) == ('docs/page.md', 4)
        assert page_line_of(lines, 3) == ('docs/page.md', 5)
        assert page_line_of(lines, 6) == ('docs/page.md', 9)

    def test_wrapped_file_keeps_the_mapping(self) -> None:
        files = render_page_files(_blocks('```python\nawait go()\n```\n'))
        lines = files['chain.py'].split('\n')
        assert page_line_of(lines, 3) == ('docs/page.md', 2)

    def test_line_above_the_first_source_comment_has_no_page_line(self) -> None:
        assert page_line_of(['x = 1'], 1) is None


class TestExtractAll:
    def test_writes_a_folder_per_page_and_removes_the_folders_of_an_earlier_run(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        docs = root / 'website' / 'src' / 'content' / 'docs'
        docs.mkdir(parents=True)
        (docs / 'page.md').write_text('```python\nx = 1\n```\n')
        (docs / 'empty.md').write_text('no code\n')
        (root / 'clients' / 'python' / 'perennial' / '.agents' / 'skills').mkdir(parents=True)
        output = tmp_path / 'out'
        stale = output / 'old_page'
        stale.mkdir(parents=True)
        (stale / '.docs_page').write_text('')
        (stale / 'chain.py').write_text('x = 1\n')
        assert extract_all(root, output) == ()
        assert sorted(path.name for path in output.iterdir()) == ['website_src_content_docs_page']
        assert (output / 'website_src_content_docs_page' / 'chain.py').exists()

    def test_returns_the_errors_of_every_page(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        docs = root / 'website' / 'src' / 'content' / 'docs'
        docs.mkdir(parents=True)
        (docs / 'a.md').write_text('```python\nx = (\n```\n')
        (docs / 'b.md').write_text('<!-- check: bogus -->\n```python\nx = 1\n```\n')
        (root / 'clients' / 'python' / 'perennial' / '.agents' / 'skills').mkdir(parents=True)
        errors = extract_all(root, tmp_path / 'out')
        assert sorted(type(error).__name__ for error in errors) == ['UnknownMarker', 'UnparsableBlock']

    def test_missing_doc_root_is_an_error(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        docs = root / DOC_ROOTS[0]
        docs.mkdir(parents=True)
        (docs / 'page.md').write_text('```python\nx = 1\n```\n')
        errors = extract_all(root, tmp_path / 'out')
        assert errors == (MissingDocRoot(root=DOC_ROOTS[1]),)
        assert describe_error(errors[0]) == 'clients/python/perennial/.agents/skills: docs root folder is missing'

    def test_empty_doc_roots_with_no_pages_is_an_error(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        for doc_root in DOC_ROOTS:
            (root / doc_root).mkdir(parents=True)
        errors = extract_all(root, tmp_path / 'out')
        assert errors == (NoPagesFound(roots=DOC_ROOTS),)
        assert 'no docs pages found' in describe_error(errors[0])

    def test_pages_with_no_python_blocks_is_an_error(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        for doc_root in DOC_ROOTS:
            (root / doc_root).mkdir(parents=True)
        (root / DOC_ROOTS[0] / 'page.md').write_text('text only\n\n```bash\nls\n```\n')
        errors = extract_all(root, tmp_path / 'out')
        assert errors == (NoBlocksFound(page_count=1),)
        assert describe_error(errors[0]) == 'no checkable python blocks found across 1 pages'

    def test_pages_with_only_skipped_python_blocks_is_an_error(self, tmp_path: Path) -> None:
        root = tmp_path / 'repo'
        for doc_root in DOC_ROOTS:
            (root / doc_root).mkdir(parents=True)
        (root / DOC_ROOTS[0] / 'page.md').write_text(
            '<!-- check: skip partial -- no context -->\n```python\nx = 1\n```\n'
        )
        errors = extract_all(root, tmp_path / 'out')
        assert errors == (NoBlocksFound(page_count=1),)

    @pytest.mark.parametrize('scenario', ['missing_root', 'no_pages', 'no_blocks'])
    def test_check_main_fails_without_running_pyright_on_empty_tree(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        scenario: Literal['missing_root', 'no_pages', 'no_blocks'],
    ) -> None:
        root = tmp_path / 'repo'
        match scenario:
            case 'missing_root':
                pass
            case 'no_pages':
                for doc_root in DOC_ROOTS:
                    (root / doc_root).mkdir(parents=True)
            case 'no_blocks':
                for doc_root in DOC_ROOTS:
                    (root / doc_root).mkdir(parents=True)
                (root / DOC_ROOTS[0] / 'page.md').write_text('no code here\n')
            case _:
                assert_never(scenario)

        def _forbid_pyright(repo_root: Path, output_dir: Path) -> PyrightNotRun:
            raise AssertionError(f'pyright must not run on empty extraction: {repo_root}, {output_dir}')

        monkeypatch.setattr(docs_check, 'run_pyright', _forbid_pyright)
        assert docs_check.main(['check.py', '--repository', str(root)]) == 1
        assert capsys.readouterr().err.strip() != ''

    def test_a_page_that_does_not_read_leaves_the_check_of_the_others(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        root = tmp_path / 'repo'
        for doc_root in DOC_ROOTS:
            (root / doc_root).mkdir(parents=True)
        (root / DOC_ROOTS[0] / 'bad.md').write_text('```python\nx = (\n```\n')
        (root / DOC_ROOTS[0] / 'good.md').write_text('```python\nx = 1\n```\n')
        checked: list[Path] = []

        def _no_findings(repo_root: Path, output_dir: Path) -> tuple[Finding, ...]:
            checked.append(repo_root)
            return ()

        monkeypatch.setattr(docs_check, 'run_pyright', _no_findings)
        assert docs_check.main(['check.py', '--repository', str(root)]) == 1
        assert checked == [root.resolve()]
        assert 'bad.md' in capsys.readouterr().err


def test_the_check_runs_pyright_in_strict_mode() -> None:
    config = pyright_config(Path('repository'))
    turned_off = sorted(rule for rule, setting in config.items() if setting == 'none')
    assert config['typeCheckingMode'] == 'strict'
    assert turned_off == ['reportRedeclaration', 'reportUnusedExpression']
