"""Unit tests for the proof manifest, safety rules, resolver, rollup, and CLI."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path

from faults.runner.cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE_OR_REFUSED, run_cli
from faults.runner.execute import (
    HostCapabilities,
    _classify_cargo_output,
    _classify_pytest_output,
    missing_requirements_for,
    parse_harness_report_rows,
)
from faults.runner.manifest import (
    ManifestSchemaError,
    UnknownGuaranteeError,
    load_manifest,
    select_entries,
)
from faults.runner.model import (
    CellKind,
    ClientKind,
    EntryResult,
    Err,
    ManifestEntry,
    Ok,
    Requirement,
    RunnerKind,
    SelectAll,
    SelectClient,
    SelectGuarantee,
    Verdict,
)
from faults.runner.report import (
    RunReportMetadata,
    build_rollups,
    rollup_verdicts,
    write_run_report,
)
from faults.runner.resolve import resolve_entries
from faults.runner.safety import (
    FORBIDDEN_ENV_VARS,
    OPT_IN_ENV,
    PGBOUNCER_TX_URL_ENV,
    TEST_DB_URL_ENV,
    MissingDatabaseUrlError,
    MissingOptInError,
    MissingPoolerUrlError,
    SafetyConfig,
    sanitized_subprocess_env,
    validate_execution_safety,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / 'faults' / 'manifest.toml'


def _sample_entry(
    *,
    cell: str = 'task-end-once/fence-logic',
    guarantee: str = 'task-end-once',
    client: ClientKind = ClientKind.CORE,
    runner: RunnerKind = RunnerKind.PYTEST,
    entry_id: str = 'clients/python/tests/unit/test_workflow_limits.py::TestNodeLimit::test_a_spec_over_the_limit_raises_hrs_038',
    requires: tuple[Requirement, ...] = (),
    kind: CellKind = CellKind.LINK,
) -> ManifestEntry:
    return ManifestEntry(
        cell=cell,
        guarantee=guarantee,
        client=client,
        runner=runner,
        id=entry_id,
        requires=requires,
        kind=kind,
    )


def test_real_manifest_loads_with_expected_guarantee_and_cell_counts() -> None:
    res = load_manifest(MANIFEST_PATH)
    assert isinstance(res, Ok), res
    manifest = res.value

    # 44 catalog guarantees + send-in (4 cells)
    assert len(manifest.guarantees) == 45
    assert 'task-end-once' in manifest.guarantees
    assert 'send-in' in manifest.guarantees
    assert 'type-contract' in manifest.guarantees

    # Every cell in the matrix (171 distinct cells across 5.2-5.6)
    cell_kind_by_cell: dict[str, CellKind] = {}
    for entry in manifest.entries:
        if entry.cell not in cell_kind_by_cell:
            cell_kind_by_cell[entry.cell] = entry.kind

    assert len(cell_kind_by_cell) == 171
    kind_counts = Counter(cell_kind_by_cell.values())
    assert kind_counts[CellKind.ROW] == 81
    assert kind_counts[CellKind.ROW_CALIBRATION] == 3
    assert kind_counts[CellKind.LINK] == 51
    assert kind_counts[CellKind.SUITE_GAP] == 33
    assert kind_counts[CellKind.UNMAPPED] == 3


def test_select_entries_client_includes_core_and_excludes_other_clients() -> None:
    res = load_manifest(MANIFEST_PATH)
    assert isinstance(res, Ok), res
    manifest = res.value

    for target_client in (ClientKind.PYTHON, ClientKind.RUST, ClientKind.TYPESCRIPT):
        selected = select_entries(manifest, SelectClient(client=target_client))
        assert isinstance(selected, Ok)
        clients_seen = {e.client for e in selected.value}
        assert target_client in clients_seen
        assert ClientKind.CORE in clients_seen
        assert clients_seen <= {target_client, ClientKind.CORE}

    unknown = select_entries(manifest, SelectGuarantee(guarantees=('no-such-guarantee',)))
    assert isinstance(unknown, Err)
    assert isinstance(unknown.error, UnknownGuaranteeError)

    all_selected = select_entries(manifest, SelectAll())
    assert isinstance(all_selected, Ok)
    assert len(all_selected.value) == len(manifest.entries)


def test_manifest_schema_rejects_invalid_shapes(tmp_path: Path) -> None:
    bad_cargo = tmp_path / 'bad_cargo.toml'
    bad_cargo.write_text(
        'version = 1\nguarantees = ["g1"]\n\n'
        '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "rust"\n'
        'runner = "cargo"\nid = "horsies-core missing_exact_flag"\n'
        'requires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    res = load_manifest(bad_cargo)
    assert isinstance(res, Err)
    assert isinstance(res.error, ManifestSchemaError)

    bad_feature = tmp_path / 'bad_feature.toml'
    bad_feature.write_text(
        'version = 1\nguarantees = ["g1"]\n\n'
        '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\n'
        'runner = "pytest"\nid = "a.py::test_x"\n'
        'cargo_features = ["web"]\nrequires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    res2 = load_manifest(bad_feature)
    assert isinstance(res2, Err)
    assert isinstance(res2.error, ManifestSchemaError)


def test_safety_requires_explicit_opt_in_and_strict_db_variables() -> None:
    db_entry = _sample_entry(requires=(Requirement.POSTGRES_CREATEDB,))
    pgb_entry = _sample_entry(
        cell='pooler-support/smoke',
        guarantee='pooler-support',
        requires=(Requirement.POSTGRES_CREATEDB, Requirement.PGBOUNCER),
    )

    # Refuses without opt-in even if DB URL is set
    no_opt = validate_execution_safety(
        [db_entry],
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/horsies'},
        opt_in_flag=False,
        require_pooler_if_selected=True,
    )
    assert isinstance(no_opt, Err)
    assert isinstance(no_opt.error, MissingOptInError)

    # Ignores DATABASE_URL, DB_PASSWORD, HORSES_E2E_DB_URL, HORSIES_TEST_DATABASE_URL_DIRECT
    forbidden_only_env = {
        OPT_IN_ENV: '1',
        'DATABASE_URL': 'postgresql://postgres:secret@localhost:5432/prod',
        'DB_PASSWORD': 'secret',
        'HORSES_E2E_DB_URL': 'postgresql://postgres:secret@localhost:5432/old',
        'HORSIES_TEST_DATABASE_URL_DIRECT': 'postgresql://postgres:secret@localhost:5432/old',
    }
    missing_db = validate_execution_safety(
        [db_entry],
        env=forbidden_only_env,
        opt_in_flag=False,
        require_pooler_if_selected=True,
    )
    assert isinstance(missing_db, Err)
    assert isinstance(missing_db.error, MissingDatabaseUrlError)
    assert missing_db.error.variable == TEST_DB_URL_ENV

    # Requires pooler URL when targeted directly
    missing_pgb = validate_execution_safety(
        [pgb_entry],
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/horsies'},
        opt_in_flag=True,
        require_pooler_if_selected=True,
    )
    assert isinstance(missing_pgb, Err)
    assert isinstance(missing_pgb.error, MissingPoolerUrlError)
    assert missing_pgb.error.variable == PGBOUNCER_TX_URL_ENV

    # Allows missing pooler URL when require_pooler_if_selected=False (--all)
    ok_all = validate_execution_safety(
        [pgb_entry],
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/horsies'},
        opt_in_flag=True,
        require_pooler_if_selected=False,
    )
    assert isinstance(ok_all, Ok)
    assert ok_all.value.pgbouncer_transaction_url is None

    # Sanitized subprocess env strips all forbidden variables
    clean = sanitized_subprocess_env(
        {
            **forbidden_only_env,
            'PATH': '/usr/bin',
        },
        SafetyConfig(
            test_database_url='postgresql://u:p@db:5432/horsies',
            pgbouncer_transaction_url='postgresql://u:p@pgb:6432/horsies',
        ),
    )
    for var in FORBIDDEN_ENV_VARS:
        assert var not in clean
    assert clean[TEST_DB_URL_ENV] == 'postgresql://u:p@db:5432/horsies'
    assert clean[PGBOUNCER_TX_URL_ENV] == 'postgresql://u:p@pgb:6432/horsies'
    assert clean['HORSIES_PGBOUNCER_TEST'] == '1'


def test_missing_requirements_names_all_unmet_capabilities() -> None:
    caps = HostCapabilities(
        has_postgres_createdb=True,
        has_pgbouncer=False,
        has_docker_toxiproxy=False,
        profile='fast',
        has_virt=False,
        has_scale=False,
        has_native_addon=False,
        has_parity_rust_bin=False,
        has_bun=False,
        has_cargo=True,
    )
    cal_entry = _sample_entry(
        runner=RunnerKind.HARNESS_ROW,
        entry_id='L7',
        requires=(Requirement.DOCKER_TOXIPROXY, Requirement.PROFILE_DEFAULT_BOUNDS),
        kind=CellKind.ROW_CALIBRATION,
    )
    assert missing_requirements_for(cal_entry, caps) == (
        'docker-toxiproxy',
        'profile=default-bounds',
    )

    missing_entry = _sample_entry(
        runner=RunnerKind.MISSING,
        entry_id='SUITE-GAP',
        kind=CellKind.SUITE_GAP,
    )
    assert missing_requirements_for(missing_entry, caps) == ('unbuilt',)


def test_rollup_priority_and_report_files(tmp_path: Path) -> None:
    assert rollup_verdicts([]) is Verdict.NOT_EXERCISED
    assert rollup_verdicts([Verdict.GREEN, Verdict.AMBER]) is Verdict.AMBER
    assert rollup_verdicts([Verdict.AMBER, Verdict.NOT_EXERCISED]) is Verdict.NOT_EXERCISED
    assert rollup_verdicts([Verdict.NOT_EXERCISED, Verdict.INCONCLUSIVE]) is Verdict.INCONCLUSIVE
    assert rollup_verdicts([Verdict.INCONCLUSIVE, Verdict.SETUP_FAILED]) is Verdict.SETUP_FAILED
    assert rollup_verdicts([Verdict.SETUP_FAILED, Verdict.RED]) is Verdict.RED

    results = [
        EntryResult(
            cell='g1/c1',
            guarantee='g1',
            client=ClientKind.CORE,
            runner=RunnerKind.PYTEST,
            id='a.py::test_1',
            kind=CellKind.LINK,
            verdict=Verdict.GREEN,
            duration_s=0.5,
            detail='ok',
        ),
        EntryResult(
            cell='g1/c1',
            guarantee='g1',
            client=ClientKind.PYTHON,
            runner=RunnerKind.MISSING,
            id='SUITE-GAP',
            kind=CellKind.SUITE_GAP,
            verdict=Verdict.NOT_EXERCISED,
            duration_s=0.0,
            detail='missing test',
            missing_requirements=('unbuilt',),
        ),
        EntryResult(
            cell='g1/c2',
            guarantee='g1',
            client=ClientKind.PYTHON,
            runner=RunnerKind.HARNESS_ROW,
            id='L1',
            kind=CellKind.ROW,
            verdict=Verdict.RED,
            duration_s=12.0,
            detail='outage lost result',
        ),
    ]
    cells, guarantees = build_rollups(results)
    assert len(cells) == 2
    assert cells[0].verdict is Verdict.NOT_EXERCISED
    assert cells[1].verdict is Verdict.RED
    assert len(guarantees) == 1
    assert guarantees[0].verdict is Verdict.RED

    json_path, md_path = write_run_report(
        tmp_path,
        metadata=RunReportMetadata(
            run_id='run123',
            git_sha='abc123def456',
            selector='--all',
            profile='fast',
            started_at='2026-01-01T00:00:00+00:00',
            finished_at='2026-01-01T00:01:00+00:00',
        ),
        results=results,
    )
    payload = json.loads(json_path.read_text(encoding='utf-8'))
    assert payload['run_id'] == 'run123'
    assert payload['git_sha'] == 'abc123def456'
    assert payload['guarantees'][0]['verdict'] == 'RED'
    assert payload['cells'][0]['verdict'] == 'NOT_EXERCISED'
    md = md_path.read_text(encoding='utf-8')
    assert 'abc123def456' in md
    assert '`g1/c1`' in md
    assert '**RED**' in md


def test_resolve_only_fails_closed_on_missing_targets(tmp_path: Path) -> None:
    broken_manifest = tmp_path / 'broken.toml'
    broken_manifest.write_text(
        'version = 1\n'
        'guarantees = ["g1"]\n\n'
        '[[entry]]\n'
        'cell = "g1/py"\nguarantee = "g1"\nclient = "python"\nrunner = "pytest"\n'
        'id = "clients/python/tests/unit/test_workflow_limits.py::test_definitely_missing_xyz"\n'
        'requires = []\nkind = "LINK"\n\n'
        '[[entry]]\n'
        'cell = "g1/row"\nguarantee = "g1"\nclient = "python"\nrunner = "harness-row"\n'
        'id = "L999"\nrequires = ["docker-toxiproxy"]\nkind = "ROW"\n\n'
        '[[entry]]\n'
        'cell = "g1/ts-e2e"\nguarantee = "g1"\nclient = "typescript"\nrunner = "ts-e2e"\n'
        'id = "layer1-tasks::no such test title"\nrequires = ["postgres-createdb"]\nkind = "LINK"\n\n'
        '[[entry]]\n'
        'cell = "g1/ts-unit"\nguarantee = "g1"\nclient = "typescript"\nrunner = "ts-unit"\n'
        'id = "clients/typescript/tests/unit/workflow/checks.test.ts::no such test title"\n'
        'requires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    loaded = load_manifest(broken_manifest)
    assert isinstance(loaded, Ok)
    report = resolve_entries(REPO_ROOT, loaded.value.entries)
    assert not report.ok
    assert len(report.unresolved) == 4
    assert {u.cell for u in report.unresolved} == {'g1/py', 'g1/row', 'g1/ts-e2e', 'g1/ts-unit'}

    # CLI exits 1 without requiring opt-in or database URLs
    exit_code = run_cli(
        ['--resolve-only', '--manifest', str(broken_manifest)],
        repo_root=REPO_ROOT,
        env={},
    )
    assert exit_code == EXIT_FAILED


def test_cli_refuses_execution_without_opt_in_and_allows_resolve_only_with_empty_env(
    tmp_path: Path,
) -> None:
    mini = tmp_path / 'mini.toml'
    mini.write_text(
        'version = 1\n'
        'guarantees = ["workflow-limits"]\n\n'
        '[[entry]]\n'
        'cell = "workflow-limits/depth-nodes"\nguarantee = "workflow-limits"\n'
        'client = "typescript"\nrunner = "ts-unit"\n'
        'id = "clients/typescript/tests/unit/workflow/checks.test.ts::a build with 10,001 nodes: HRS-038"\n'
        'requires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    # Resolve-only succeeds with empty env and no opt-in
    rc_resolve = run_cli(
        ['--resolve-only', '--manifest', str(mini)],
        repo_root=REPO_ROOT,
        env={},
    )
    assert rc_resolve == EXIT_OK

    # Executing without opt-in exits 2 before running anything
    rc_refused = run_cli(
        ['--all', '--manifest', str(mini)],
        repo_root=REPO_ROOT,
        env={},
    )
    assert rc_refused == EXIT_USAGE_OR_REFUSED


def test_output_classifiers_and_harness_report_schema(tmp_path: Path) -> None:
    from faults.tier1.harness.report import BaselineReporter, RowRecord
    from faults.tier1.harness.report import Verdict as HarnessVerdict

    assert _classify_pytest_output(0, '1 passed in 0.1s')[0] is Verdict.GREEN
    assert _classify_pytest_output(0, '1 skipped in 0.1s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(1, '1 failed in 0.2s')[0] is Verdict.RED
    assert _classify_pytest_output(4, 'ERROR collecting')[0] is Verdict.SETUP_FAILED

    assert _classify_cargo_output(0, 'test result: ok. 1 passed; 0 failed; 0 ignored;')[0] is Verdict.GREEN
    assert _classify_cargo_output(0, 'test result: ok. 0 passed; 0 failed; 1 ignored;')[0] is Verdict.NOT_EXERCISED
    assert _classify_cargo_output(101, 'test result: FAILED. 0 passed; 1 failed; 0 ignored;')[0] is Verdict.RED
    assert _classify_cargo_output(101, 'error[E0433]: failed to resolve')[0] is Verdict.SETUP_FAILED

    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    reporter.record(
        RowRecord(
            row='L2',
            fault='SIGKILL',
            invariant='fenced <= 1',
            clients='Python',
            precondition='fenced',
            verdict=HarnessVerdict.AMBER,
            calibrated=False,
            summary='kill observed',
            duration_s=4.2,
            invariants_ok=True,
            fault_proof='live_running_at_kill=True',
            doc_limit_ref='website/src/content/docs/workers/heartbeats-recovery.md:162-168',
        ),
    )
    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    parsed = parse_harness_report_rows(payload)
    assert 'L2' in parsed
    verdict, dur, summary, doc_ref = parsed['L2']
    assert verdict is Verdict.AMBER
    assert dur == 4.2
    assert summary == 'kill observed'
    assert doc_ref == 'website/src/content/docs/workers/heartbeats-recovery.md:162-168'
