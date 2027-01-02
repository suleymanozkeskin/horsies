"""A fault row that is green within a limit cites the heading of the docs page that states the limit. This file reads texts only, so
a change of such a page needs no build of the client."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from faults.tier1.harness.report import DOC_LIMIT_REF_RE, markdown_heading_anchors, slugify_markdown_heading

REPO_ROOT = Path(__file__).resolve().parents[3]
TESTS_DIR = REPO_ROOT / 'faults/tier1/tests'
HARNESS_DIR = REPO_ROOT / 'faults/tier1/harness'


def cited_in(program: str) -> set[str]:
    """Each string of a Python program that names a heading of a docs page, however it is written: two quotes, or several parts in a row."""
    strings = (node.value for node in ast.walk(ast.parse(program)) if isinstance(node, ast.Constant) and isinstance(node.value, str))
    return {value for value in strings if re.fullmatch(r'website/src/content/docs/[^\s#]+#\S+', value)}


def test_a_citation_is_found_in_each_way_to_write_it() -> None:
    page = 'website/src/content/docs/a.md'
    program = f"ONE = '{page}#one'\nTWO = \"{page}#two\"\nTHREE = (\n    'website/src/content/docs/'\n    'a.md#three'\n)\n"
    assert cited_in(program) == {f'{page}#{name}' for name in ('one', 'two', 'three')}


def test_markdown_heading_anchors_slugifies_and_skips_code_fences() -> None:
    assert slugify_markdown_heading('Rule: Thresholds Hold the Heartbeats') == (
        'rule-thresholds-hold-the-heartbeats'
    )
    assert slugify_markdown_heading('Stale CLAIMED → PENDING') == 'stale-claimed--pending'
    sample = (
        '## Real Section\n'
        'Body text.\n'
        '```text\n'
        '# Comment Inside Fence\n'
        '```\n'
        '### Empty Section\n'
        '### Next Section\n'
        'More text.\n'
    )
    anchors = markdown_heading_anchors(sample)
    assert anchors == {
        'real-section': True,
        'empty-section': False,
        'next-section': True,
    }


def test_amber_doc_limit_refs_resolve_to_real_doc_headings() -> None:
    refs: set[str] = set()
    for py_path in [*sorted(TESTS_DIR.glob('test_*.py')), HARNESS_DIR / 'verdicts.py']:
        text = py_path.read_text(encoding='utf-8')
        # Forbid brittle line-number doc_limit_ref strings anywhere in tests or verdicts.
        line_refs = re.findall(r"['\"](website/src/content/docs/[^'\"]+:\d+(?:-\d+)?)['\"]", text)
        assert not line_refs, (
            f'{py_path.relative_to(REPO_ROOT)} must cite doc headings (path#anchor), '
            f'not line numbers: {line_refs}'
        )
        refs |= cited_in(text)

    assert len(refs) >= 5
    for ref in sorted(refs):
        m = DOC_LIMIT_REF_RE.fullmatch(ref)
        assert m is not None, f'Malformed doc_limit_ref (expected path#anchor): {ref!r}'
        doc_path = REPO_ROOT / m.group('path')
        assert doc_path.is_file(), f'doc_limit_ref file does not exist: {doc_path}'
        anchors = markdown_heading_anchors(doc_path.read_text(encoding='utf-8'))
        anchor = m.group('anchor')
        assert anchor in anchors, (
            f'doc_limit_ref {ref!r} anchor #{anchor} not found in {doc_path.name}; '
            f'available anchors: {sorted(anchors)}'
        )
        assert anchors[anchor], f'doc_limit_ref {ref!r} points to an empty section'
