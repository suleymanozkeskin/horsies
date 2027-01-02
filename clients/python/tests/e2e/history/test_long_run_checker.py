"""The checker command over a long-run history: the clean history passes and exercises every predicate; a history that is
empty, undecodable or not closed is refused; the slices of the findings are written and show their findings alone; the
promise ids exist; the form reads back every record."""

from __future__ import annotations

import dataclasses
import tomllib
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.history import check
from tests.e2e.history.findings import PREDICATE_SOURCES
from tests.e2e.history.form import (
    ANSWER_DETAILS,
    ATTEMPT_DETAILS,
    CALL_DETAILS,
    DETAIL_TYPES,
    EFFECT_DETAILS,
    END_DETAILS,
    SETTING_DETAILS,
    AttemptFact,
    HistoryClosed,
    Record,
    RunsBound,
    Setting,
    Source,
    TaskPolicy,
    WorkerLeftChildren,
    parse_history_text,
    record_from_json,
    record_json,
    write_history_file,
)
from tests.e2e.history.long_run_fixture import SCENARIO, T1, clean, drop, red, replace
from tests.e2e.history.predicates import PREDICATE_NAMES, check_history

REPOSITORY: Final = Path(__file__).resolve().parents[5]


def test_the_clean_long_run_history_passes_and_exercises_every_predicate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    path = tmp_path / 'clean.jsonl'
    write_history_file(path, clean())
    assert check.main([str(path)]) == 0, capsys.readouterr().out
    report = check_history(tuple(clean()))
    assert report.findings == ()
    assert report.not_exercised == (), report.subjects
    assert [count.predicate for count in report.subjects] == list(PREDICATE_NAMES)


def test_a_long_run_history_with_no_closing_record_is_refused_as_incomplete(tmp_path: Path) -> None:
    path = tmp_path / 'open.jsonl'
    write_history_file(path, drop(clean(), lambda detail: isinstance(detail, HistoryClosed)))
    assert check.main([str(path)]) == 2


def test_each_long_run_scenario_needs_its_own_closing_record(tmp_path: Path) -> None:
    second = Setting('long-run:seed-2', Source.LONG_RUN_PROGRAM, 0, TaskPolicy('hc_effect_once', 1, ()))
    path = tmp_path / 'two.jsonl'
    write_history_file(path, [*clean(), second])
    assert check.main([str(path)]) == 2


def test_a_history_with_no_record_is_refused_as_empty(tmp_path: Path) -> None:
    path = tmp_path / 'empty.jsonl'
    path.write_bytes(b'')
    assert check.main([str(path)]) == 2


def test_a_history_that_is_not_utf8_is_refused(tmp_path: Path) -> None:
    path = tmp_path / 'bytes.jsonl'
    path.write_bytes(b'\xff\xfe\x00not text')
    assert check.main([str(path)]) == 2


def test_a_line_whose_detail_is_not_an_object_is_a_form_violation() -> None:
    line = '{"kind":"answer","scenario":"s","source":"long_run.calls","source_order":1,"detail":null}'
    records, bad = parse_history_text(line)
    assert records == [] and len(bad) == 1 and 'not an object' in bad[0].detail


def test_a_worker_that_left_children_is_a_finding_of_children_end_with_worker(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Setting(SCENARIO, Source.LONG_RUN_WORKERS, 9, WorkerLeftChildren('w1', (123, 124)))]

    red(tmp_path, capsys, plant, 'children_end_with_worker', 'worker w1')


def test_the_slices_of_the_findings_are_written_and_show_their_findings_alone(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    planted = replace(
        clean(), AttemptFact, lambda d: (d.task_run_id, d.number) == (T1, 1),
        lambda d: dataclasses.replace(d, end_kind='failed', end_code='TASK_TIMEOUT', ended_by=None),
    )
    path, folder = tmp_path / 'planted.jsonl', tmp_path / 'slices'
    write_history_file(path, planted)
    assert check.main([str(path), '--slices', str(folder)]) == 1
    out = capsys.readouterr().out
    written = sorted(folder.iterdir())
    assert written and all(f'slice: {file}' in out for file in written), out
    for file in written:
        predicate = file.stem.split('-', 1)[1]
        assert check.main([str(file)]) == 1, file
        assert any(line.startswith(f'{predicate}: ') for line in capsys.readouterr().out.splitlines()), file


def test_every_predicate_names_promises_and_claims_that_exist() -> None:
    promises = tomllib.loads((REPOSITORY / 'spec/model/promises.toml').read_text(encoding='utf-8'))['promises']
    claims = tomllib.loads((REPOSITORY / 'spec/model/guarantees.toml').read_text(encoding='utf-8'))['claim']
    active = {entry['id'] for entry in promises if entry['status'] != 'retired'}
    claim_ids = {entry['id'] for entry in claims}
    assert tuple(PREDICATE_SOURCES) == PREDICATE_NAMES
    for name, source in PREDICATE_SOURCES.items():
        assert source.promises, name
        assert set(source.promises) <= active, (name, set(source.promises) - active)
        assert set(source.claims) <= claim_ids, (name, set(source.claims) - claim_ids)


def test_every_detail_type_of_the_form_is_in_the_table_of_the_reader() -> None:
    kinds = (*CALL_DETAILS, *ANSWER_DETAILS, *ATTEMPT_DETAILS, *END_DETAILS, *EFFECT_DETAILS, *SETTING_DETAILS)
    assert set(DETAIL_TYPES.values()) == set(kinds)
    assert len(kinds) == len(set(kinds))


def test_every_record_of_a_long_run_reads_back_equal_from_its_json() -> None:
    records = [*clean(), Setting(SCENARIO, Source.LONG_RUN_WORKERS, 9, WorkerLeftChildren('w1', (123,)))]
    for record in records:
        assert record_from_json(record_json(record)) == record, record


def test_a_line_with_a_value_that_its_enum_does_not_have_is_a_form_violation() -> None:
    line = '{"kind":"answer","scenario":"s","source":"long_run.calls","source_order":1,"detail":{"type":"CallAccepted","op_id":1,"answer":"Sent twice","run_id":"r","at_ns":1}}'
    records, bad = parse_history_text(line)
    assert records == [] and len(bad) == 1 and 'Sent twice' in bad[0].detail


def test_a_tuple_of_whole_numbers_with_a_text_in_it_is_a_form_violation() -> None:
    line = '{"kind":"setting","scenario":"s","source":"long_run.workers","source_order":1,"detail":{"type":"WorkerLeftChildren","name":"w","pids":[1,"2"]}}'
    records, bad = parse_history_text(line)
    assert records == [] and len(bad) == 1 and 'list of int' in bad[0].detail


def test_a_closing_record_reads_back_with_its_enum() -> None:
    closed = Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 0, HistoryClosed(1, 0, RunsBound.REACHED, 5))
    assert record_from_json(record_json(closed)) == closed
