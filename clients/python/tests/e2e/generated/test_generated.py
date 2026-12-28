# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The runner of generated cases (design 6). It runs what the options name and judges each case.

    pytest tests/e2e/generated/test_generated.py --gen-seed 7
    pytest tests/e2e/generated/test_generated.py --gen-case path/to/case.json
    pytest tests/e2e/generated/test_generated.py --gen-set landing --gen-shard 0/4

Without an option the file collects no case. Each case runs on the test runtime in a database of its own and needs
`PERENNIAL_TEST_DATABASE_URL` and `PERENNIAL_TEST_DATABASE_PREFIX`.

Outcomes: a case that passes passes. A failing case whose findings are all known to open corpus entries is an expected
failure of this build. A failing case with another finding fails and prints the report with the listing. An open corpus
entry is a strict expected failure: it must fail with its target finding; a pass or another finding fails the run.
"""

from __future__ import annotations

import datetime
import pathlib
from typing import Final, cast

import pytest
from tests.e2e.generated.bulk import repeat_difference
from tests.e2e.generated.case import Case, CaseTextError, parse_case
from tests.e2e.generated.checks import CheckReport, format_report
from tests.e2e.generated.corpus import CorpusEntry, CorpusFileError, load_corpus, known_open_signatures
from tests.e2e.generated.failure import report_failure, target_of
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.runner import (
    Failed,
    KnownFindings,
    NewFindings,
    NotObserved,
    Passed,
    classify,
    judge_case,
    signatures_after_running,
)
from tests.e2e.generated.selection import CorpusItem, FileItem, Item, RepeatItem, SeedItem, item_id, select_items
from tests.e2e.generated.sets import SetName, SetsFileError, ShardTextError, load_sets, parse_shard
from tests.e2e.generated.signature import Signature

NO_ITEMS: Final = 'no generated case selected: use --gen-seed, --gen-case or --gen-set'


class KnownFindingShown(Exception):
    """An open corpus entry failed with its target finding and with no finding that the open entries do not know."""


def _items(config: pytest.Config) -> tuple[Item, ...]:
    try:
        shard = parse_shard(str(config.getoption('--gen-shard')))
        sets = load_sets()
        corpus = load_corpus()
        files = tuple(_file_item(pathlib.Path(p)) for p in cast('list[str]', config.getoption('--gen-case')))  # SAFETY: `config.getoption` gives the value as it was registered in `pytest_addoption` of `conftest.py`, which fixes its type (`type=int` or a text, with the choices of `SET_NAMES`)
    except (ShardTextError, SetsFileError, CorpusFileError, CaseTextError, OSError) as failure:
        raise pytest.UsageError(f'generated cases: {failure}') from failure
    chosen = cast('SetName | None', config.getoption('--gen-set'))  # SAFETY: `config.getoption` gives the value as it was registered in `pytest_addoption` of `conftest.py`, which fixes its type (`type=int` or a text, with the choices of `SET_NAMES`)
    day_text = cast('str | None', config.getoption('--gen-date'))  # SAFETY: `config.getoption` gives the value as it was registered in `pytest_addoption` of `conftest.py`, which fixes its type (`type=int` or a text, with the choices of `SET_NAMES`)
    try:
        day = datetime.date.fromisoformat(day_text) if day_text else datetime.datetime.now(datetime.timezone.utc).date()
    except ValueError as failure:
        raise pytest.UsageError(f'--gen-date {day_text!r} is not YYYY-MM-DD') from failure
    return select_items(
        tuple(cast('list[int]', config.getoption('--gen-seed'))), files, None if chosen is None else sets[chosen], corpus, day, shard  # SAFETY: `config.getoption` gives the value as it was registered in `pytest_addoption` of `conftest.py`, which fixes its type (`type=int` or a text, with the choices of `SET_NAMES`)
    )


def _file_item(path: pathlib.Path) -> FileItem:
    return FileItem(path.name, parse_case(path.read_text(encoding='utf-8')))


def pytest_generate_tests(metafunc: pytest.Metafunc) -> None:
    if 'item' not in metafunc.fixturenames:
        return
    items = _items(metafunc.config)
    params: list[object] = []
    for item in items:
        marks: list[pytest.MarkDecorator] = []
        if isinstance(item, CorpusItem) and item.entry.status == 'open':
            marks.append(pytest.mark.xfail(strict=True, raises=KnownFindingShown, reason=item.entry.reason))
        params.append(pytest.param(item, id=item_id(item), marks=marks))
    metafunc.parametrize('item', params)


def _case_of(item: SeedItem | FileItem | CorpusItem) -> Case:
    match item:
        case SeedItem(seed=seed):
            return generate(seed)
        case FileItem(case=case):
            return case
        case CorpusItem(entry=entry):
            return entry.case


def _fail_with(case: Case, text: str) -> None:
    pytest.fail(f'{text}\n{listing(case)}', pytrace=False)


async def _report_unknown(case: Case, report: CheckReport, signatures: tuple[Signature, ...], corpus: tuple[CorpusEntry, ...]) -> str:
    target = target_of(signatures, corpus)
    if target is None:
        return f'{format_report(report)}\n{listing(case)}'
    draft = await report_failure(case, report, target, signatures_after_running)
    return draft.text


async def _run_corpus_entry(entry: CorpusEntry, corpus: tuple[CorpusEntry, ...]) -> None:
    judged = await judge_case(entry.case)
    match judged:
        case NotObserved(text=text):
            _fail_with(entry.case, f'corpus {entry.name}: the case was not observed: {text}')
        case Passed():
            return
        case Failed(report=report, signatures=signatures):
            if entry.status == 'fixed':
                text = await _report_unknown(entry.case, report, signatures, corpus)
                pytest.fail(f'corpus {entry.name} is fixed but fails:\n{text}', pytrace=False)
            known = known_open_signatures(corpus)
            if entry.target not in signatures:
                _fail_with(entry.case, f'corpus {entry.name}: the target {entry.target.text()} is gone:\n{format_report(report)}')
            other = tuple(s for s in signatures if s not in known)
            if other:
                text = await _report_unknown(entry.case, report, other, corpus)
                pytest.fail(f'corpus {entry.name}: a new finding:\n{text}', pytrace=False)
            raise KnownFindingShown(entry.name)


async def _run_case(case: Case, corpus: tuple[CorpusEntry, ...]) -> None:
    judged = await judge_case(case)
    match judged:
        case Passed():
            return
        case NotObserved(text=text):
            _fail_with(case, f'seed {case.seed}: the case was not observed: {text}')
        case Failed(report=report, signatures=signatures):
            match classify(signatures, corpus):
                case KnownFindings(names=names):
                    pytest.xfail(f'known finding of this build (corpus {", ".join(names)}): {report.broken}')
                case NewFindings():
                    text = await _report_unknown(case, report, signatures, corpus)
                    pytest.fail(text, pytrace=False)


async def _run_twice(seed: int) -> None:
    case = generate(seed)
    first, second = await judge_case(case), await judge_case(case)
    if isinstance(first, NotObserved) or isinstance(second, NotObserved):
        _fail_with(case, f'seed {seed}: a run was not observed: {first} / {second}')
        return
    difference = repeat_difference(first.report, second.report)
    if difference is not None:
        _fail_with(case, f'seed {seed}: two runs disagree: {difference}')


@pytest.mark.asyncio
async def test_generated_case(item: Item) -> None:
    corpus = load_corpus()
    match item:
        case CorpusItem(entry=entry):
            await _run_corpus_entry(entry, corpus)
        case RepeatItem(seed=seed):
            await _run_twice(seed)
        case SeedItem() | FileItem():
            await _run_case(_case_of(item), corpus)
