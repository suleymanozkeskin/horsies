"""Package 6 checks: sets, shards, selection, signatures, listing and the corpus files. No database, no build."""

from __future__ import annotations

import dataclasses
import datetime
import json
import pathlib
from typing import get_args

import pytest
from tests.e2e.generated.case import CancelRun, Mode, MoveToVersion, PauseRun, RepeatStart, ResumeRun, SendSignal, canonical_json, parse_case
from tests.e2e.generated.checks import CheckReport, Finding
from tests.e2e.generated.corpus import (
    CorpusEntry,
    CorpusFileError,
    entry_text,
    known_open_signatures,
    load_corpus,
    parse_entry,
    save_entry,
)
from tests.e2e.generated.failure import draft_entry, format_failure, report_failure_sync
from tests.e2e.generated.generate import generate
from tests.e2e.generated.listing import listing
from tests.e2e.generated.live_pins import LivePinsError, read_pinned_seeds
from tests.e2e.generated.moves import case_size
from tests.e2e.generated.runner import KnownFindings, NewFindings, classify
from tests.e2e.generated.selection import CorpusItem, FileItem, RepeatItem, SeedItem, ids_of_shard, item_id, select_items
from tests.e2e.generated.shrink import Shrunk
from tests.e2e.generated.signature import Signature, difference_path, signature_of, subject_kind_of
from tests.e2e.generated.sets import (
    FRESH_SEED_BLOCK,
    FixedSeeds,
    FreshSeeds,
    SetSpec,
    SkippedSeed,
    SetsFileError,
    corpus_reserved,
    Shard,
    ShardTextError,
    load_sets,
    parse_shard,
    seeds_of,
)
from tests.e2e.generated.validate import validate

DAY = datetime.date(2026, 12, 19)
SKIPPED = {s.seed for s in load_sets()['landing'].seeds.skipped}  # type: ignore[union-attr]  # SAFETY: the observation is a JSON object whose shape this test knows; its type does not declare the shape
HISTORY = Signature('engine_clean', 'app.history PATH', 'HistoryReadContract', None)
STATE = Signature('engine_clean', 'app.state PATH', 'ReadTaskStateAnsRunQueueNotQueued', None)


def entry(name: str, status: str, known: tuple[Signature, ...], seed: int = 3) -> CorpusEntry:
    return CorpusEntry(
        name=name,
        case=generate(seed),
        target=known[0],
        known=known,
        reason='a reason',
        saved_on=DAY,
        status=status,  # type: ignore[arg-type]  # SAFETY: the test builds the case from plain values; the checker cannot match them to the closed types of the case
    )


# --- sets and shards -----------------------------------------------------------------------------------------------


def test_the_sets_file_has_the_three_sets_of_the_design() -> None:
    sets = load_sets()
    landing = sets['landing'].seeds
    assert isinstance(landing, FixedSeeds) and (landing.first_seed, landing.count) == (1, 200)
    assert sets['nightly'].seeds == FreshSeeds(2000) and sets['nightly'].repeat_cases == 50
    assert sets['gate'].seeds == FreshSeeds(10000) and sets['gate'].repeat_cases == 200


def test_fixed_seeds_do_not_depend_on_the_day_and_fresh_seeds_are_the_block_of_the_day() -> None:
    landing, nightly = load_sets()['landing'], load_sets()['nightly']
    assert seeds_of(landing, DAY) == seeds_of(landing, DAY + datetime.timedelta(days=9)) == tuple(s for s in range(1, 201) if s not in SKIPPED)
    today, tomorrow = seeds_of(nightly, DAY), seeds_of(nightly, DAY + datetime.timedelta(days=1))
    assert len(today) == 2000 and today[0] == DAY.toordinal() * FRESH_SEED_BLOCK
    assert not set(today) & set(tomorrow) and not set(today) & set(seeds_of(landing, DAY))
    assert max(tomorrow) < 2**64


@pytest.mark.parametrize(
    ('text', 'cause'),
    [
        ('[landing]\nfirst_seed = 1\nfixed_seeds = 0\nrepeat_cases = 0\n', 'fixed_seeds'),
        ('[landing]\nfirst_seed = 1\nfixed_seeds = 2\nrepeat_cases = 3\n', 'repeat_cases'),
        ('[landing]\nfirst_seed = 1\nfixed_seeds = 2\nrepeat_cases = 0\n', 'nightly is missing'),
        ('[other]\n', 'unknown sets'),
        ('this is not toml', 'cannot be read'),
    ],
)
def test_a_bad_sets_file_is_refused_with_its_cause(tmp_path: pathlib.Path, text: str, cause: str) -> None:
    path = tmp_path / 'sets.toml'
    path.write_text(text, encoding='utf-8')
    with pytest.raises(SetsFileError) as refused:
        load_sets(path)
    assert cause.split(' ')[0] in str(refused.value) or cause in str(refused.value)


@pytest.mark.parametrize(
    'skip',
    ['skip_seeds = [{ seed = 99, reason = "x" }]', 'skip_seeds = [{ seed = 1, reason = "" }]', 'skip_seeds = [{ seed = 1, reason = "x" }, { seed = 1, reason = "y" }]'],
)
def test_a_bad_skipped_seed_is_refused(tmp_path: pathlib.Path, skip: str) -> None:
    path = tmp_path / 'sets.toml'
    body = 'repeat_cases = 0\n'
    path.write_text(
        f'[landing]\nfirst_seed = 1\nfixed_seeds = 5\n{body}{skip}\n[nightly]\nfresh_seeds = 3\n{body}[gate]\nfresh_seeds = 3\n{body}',
        encoding='utf-8',
    )
    with pytest.raises(SetsFileError, match='landing'):
        load_sets(path)


def test_a_fresh_count_above_the_day_block_is_refused(tmp_path: pathlib.Path) -> None:
    body = 'repeat_cases = 0\n'
    path = tmp_path / 'sets.toml'
    path.write_text(
        f'[landing]\nfirst_seed = 1\nfixed_seeds = 2\n{body}[nightly]\nfresh_seeds = {FRESH_SEED_BLOCK + 1}\n{body}[gate]\nfresh_seeds = 3\n{body}',
        encoding='utf-8',
    )
    with pytest.raises(SetsFileError, match='seed block'):
        load_sets(path)


def test_the_shards_of_the_test_ids_run_each_test_once_in_any_order_of_collection() -> None:
    ids = [f'test_a.py::test_case[seed-{seed}]' for seed in range(23)]
    # Each process of a run collects for itself, so the orders can differ.
    chosen = [ids_of_shard(ids if index % 2 else ids[::-1], Shard(index, 4)) for index in range(4)]
    assert sorted(test_id for shard in chosen for test_id in shard) == sorted(ids)
    assert {len(shard) for shard in chosen} == {5, 6}


def test_shards_partition_the_items_and_a_bad_shard_text_is_refused() -> None:
    shards = [parse_shard(f'{i}/4') for i in range(4)]
    for position in range(50):
        assert sum(s.holds(position) for s in shards) == 1
    assert parse_shard('0/1').holds(7)
    for text in ('', '4/4', '1', 'a/b', '0/0', '-1/2'):
        with pytest.raises(ShardTextError):
            parse_shard(text)


def test_a_set_selects_its_seeds_its_repeats_and_the_corpus_and_the_shards_split_them() -> None:
    spec = SetSpec('landing', FixedSeeds(10, 5, (SkippedSeed(12, 'a reason'),)), 2)
    corpus = (entry('c1', 'open', (HISTORY,)),)
    items = select_items((), (), spec, corpus, DAY, Shard(0, 1))
    assert [item_id(i) for i in items] == ['seed-10', 'seed-11', 'seed-13', 'seed-14', 'twice-10', 'twice-11', 'corpus-c1']
    split = [select_items((), (), spec, corpus, DAY, Shard(i, 3)) for i in range(3)]
    assert sorted(item_id(i) for part in split for i in part) == sorted(item_id(i) for i in items)


def test_a_seed_and_a_file_run_alone_without_the_corpus() -> None:
    case = generate(4)
    items = select_items((9,), (FileItem('x.json', case),), None, (entry('c1', 'open', (HISTORY,)),), DAY, Shard(0, 1))
    assert items == (SeedItem(9), FileItem('x.json', case))
    assert not any(isinstance(i, (CorpusItem, RepeatItem)) for i in items)


# --- signature -----------------------------------------------------------------------------------------------------


def test_a_signature_drops_paths_and_numbers_and_keeps_the_invariant_and_the_engine_code() -> None:
    assert subject_kind_of('r.s0.c3.s1 attempt 2') == 'PATH attempt N'
    finding = Finding('engine_clean', 'app.history r.s0', 'x', 'conversion: a core invariant is broken: HistoryReadContract', None)
    assert signature_of(finding) == HISTORY
    other = Finding('model_end', 'r.s1', {'end': 'COMPLETED', 'value': 1}, {'end': 'CANCELLED', 'value': 1}, 3)
    assert signature_of(other) == Signature('model_end', 'PATH', None, '/end')
    two_paths = Finding('model_end', 'r.s9', {'end': 'COMPLETED'}, {'end': 'FAILED'}, 0)
    assert signature_of(two_paths) == signature_of(other)
    elsewhere = Finding('model_end', 'r.s9', {'end': 'COMPLETED', 'value': {'a': 1}}, {'end': 'COMPLETED', 'value': {'a': 2}}, 0)
    assert signature_of(elsewhere) != signature_of(other)


def test_the_difference_path_names_keys_and_enters_a_list_without_its_position() -> None:
    assert difference_path({'a': {'b': [1, {'c': 1}]}}, {'a': {'b': [1, {'c': 2}]}}) == '/a/b[]/c'
    assert difference_path({'a': 1}, {'b': 1}) == '/a'
    assert difference_path({'a': [1]}, {'a': [1, 2]}) == '/a[]'
    assert difference_path('x', 'y') == ''


# --- classify ------------------------------------------------------------------------------------------------------


def test_findings_that_open_entries_know_are_known_and_any_other_finding_is_new() -> None:
    corpus = (entry('history', 'open', (HISTORY,)), entry('state', 'open', (STATE,), 4), entry('old', 'fixed', (HISTORY,), 5))
    assert classify((HISTORY, STATE), corpus) == KnownFindings(('history', 'state'))
    new = Signature('model_end', 'PATH', None, '/class')
    assert classify((HISTORY, new), corpus) == NewFindings((new,))
    assert classify((HISTORY,), (entry('old', 'fixed', (HISTORY,)),)) == NewFindings((HISTORY,))
    assert known_open_signatures(corpus) == frozenset({HISTORY, STATE})


# --- listing -------------------------------------------------------------------------------------------------------


def test_the_listing_shows_every_run_and_event_and_fault_of_one_hundred_cases() -> None:
    for seed in range(1, 101):
        case = generate(seed)
        text = listing(case)
        assert text == listing(case)
        assert f'seed {case.seed}' in text
        for event in case.events:
            match event.kind:
                case SendSignal(signal=signal):
                    word = f'send {signal} to'
                case CancelRun():
                    word = 'cancel'
                case PauseRun():
                    word = 'pause'
                case ResumeRun():
                    word = 'resume'
                case MoveToVersion():
                    word = 'move'
                case RepeatStart():
                    word = 'start'
            assert f'{word} {event.kind.path}' in text
        for fault in case.faults:
            assert fault.point in text


# --- corpus files --------------------------------------------------------------------------------------------------


def test_an_entry_survives_its_file(tmp_path: pathlib.Path) -> None:
    saved = entry('one', 'open', (HISTORY, STATE))
    path = save_entry(saved, tmp_path)
    assert parse_entry(path) == saved
    assert path.read_text(encoding='utf-8') == entry_text(saved)
    assert load_corpus(tmp_path) == (saved,)
    assert load_corpus(tmp_path / 'absent') == ()


def test_a_bad_corpus_file_is_refused_with_its_name_and_cause(tmp_path: pathlib.Path) -> None:
    good = json.loads(entry_text(entry('one', 'open', (HISTORY,))))
    cases = {
        'one': dict(good, status='stuck'),
        'two': dict(good, name='other'),
        'three': {k: v for k, v in good.items() if k != 'reason'},
        'four': dict(good, case={'t': 'Case'}),
    }
    for stem, data in cases.items():
        path = tmp_path / f'{stem}.json'
        path.write_text(json.dumps(data), encoding='utf-8')
        with pytest.raises(CorpusFileError, match=f'{stem}.json'):
            parse_entry(path)
    (tmp_path / 'five.json').write_text('{', encoding='utf-8')
    with pytest.raises(CorpusFileError, match='cannot be read'):
        parse_entry(tmp_path / 'five.json')


def test_the_corpus_of_the_repository_holds_valid_cases_and_its_entries_name_their_target() -> None:
    corpus = load_corpus()
    assert len(corpus) <= corpus_reserved()
    for saved in corpus:
        assert validate(saved.case) == (), saved.name
        assert saved.target in saved.known, saved.name
        assert saved.reason and saved.saved_on <= datetime.date.today()
        assert parse_case(canonical_json(saved.case)) == saved.case
        assert dataclasses.replace(saved.case) == saved.case
    assert len({s.name for s in corpus}) == len(corpus)


# --- live pins and the failure report ------------------------------------------------------------------------------


def test_the_live_pins_are_read_from_the_test_live_assignment(tmp_path: pathlib.Path) -> None:
    source = tmp_path / 'test_live.py'
    source.write_text("LIVE_SEEDS: Final[dict[str, tuple[int, ...]]] = {'isolated': (4, 5), 'mixed': (9,)}\n", encoding='utf-8')
    assert read_pinned_seeds(source) == (('isolated', 4), ('isolated', 5), ('mixed', 9))
    source.write_text('LIVE_SEEDS = {}\n', encoding='utf-8')
    assert read_pinned_seeds(source) == ()
    source.write_text('LIVE_SEEDS = 3\n', encoding='utf-8')
    with pytest.raises(LivePinsError, match='table'):
        read_pinned_seeds(source)
    source.write_text("LIVE_SEEDS = {'other': (1,)}\n", encoding='utf-8')
    with pytest.raises(LivePinsError, match='unknown mode'):
        read_pinned_seeds(source)
    source.write_text('OTHER = 1\n', encoding='utf-8')
    with pytest.raises(LivePinsError, match='no LIVE_SEEDS'):
        read_pinned_seeds(source)
    pinned = read_pinned_seeds()
    assert {mode for mode, _ in pinned} == set(get_args(Mode))
    assert len(pinned) == 12
    assert all(len(seeds) == 3 for seeds in ([seed for mode_, seed in pinned if mode_ == mode] for mode in get_args(Mode)))


def test_a_model_disagreement_report_prints_the_seed_the_shrunk_case_and_the_corpus_entry() -> None:
    case = generate(7)
    small = generate(11)
    target = Signature('model_end', 'PATH', None, '/end')
    report = CheckReport(
        seed=case.seed,
        mode=case.mode,
        case_text=canonical_json(case),
        findings=(Finding('model_end', 'r', {'end': 'COMPLETED'}, {'end': 'FAILED'}, 0),),
        faults_not_reached=(),
        unchecked=(),
        choice_points=(),
        assumptions=frozenset(),
    )
    result = Shrunk(case=small, size_before=case_size(case), size_after=case_size(small), runs=2, rounds=1, stop='fixed_point')
    entry = draft_entry(small, target, (target,), datetime.date(2026, 12, 22))
    text = format_failure(case, report, result, target, entry)
    assert f'seed {int(case.seed, 16)} ({case.seed})' in text
    assert listing(small) in text
    assert f'corpus entry to add: {entry.name}.json' in text
    assert entry_text(entry).rstrip('\n') in text


def test_report_failure_shrinks_inside_the_report_bound_and_gives_an_open_entry() -> None:
    case = generate(7)
    target = Signature('model_end', 'PATH', None, '/end')
    report = CheckReport(
        seed=case.seed,
        mode=case.mode,
        case_text=canonical_json(case),
        findings=(Finding('model_end', 'r', {'end': 'COMPLETED'}, {'end': 'FAILED'}, 0),),
        faults_not_reached=(),
        unchecked=(),
        choice_points=(),
        assumptions=frozenset(),
    )
    draft = report_failure_sync(case, report, target, lambda candidate: (target,), datetime.date(2026, 12, 22))
    assert draft.target == target
    assert draft.entry.status == 'open'
    assert draft.entry.target == target
    assert 'shrunk case:' in draft.text
    assert 'corpus entry to add:' in draft.text
    assert case_size(draft.entry.case) <= case_size(case)
