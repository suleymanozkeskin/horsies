"""Unit tests for the proof manifest, safety rules, resolver, rollup, and CLI."""

from __future__ import annotations

import importlib
import json
import os
import re
import tomllib
from collections import Counter
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from faults.runner.cli import EXIT_FAILED, EXIT_OK, EXIT_USAGE_OR_REFUSED, run_cli
from faults.runner.execute import (
    _run_pytest_entry,
    HostCapabilities,
    _classify_bun_test_output,
    _classify_cargo_output,
    _classify_pytest_output,
    _classify_ts_output,
    _harness_row_pytest_targets,
    _split_harness_entries_by_tier,
    _ts_test_command,
    missing_requirements_for,
    parse_failed_row_tests,
    parse_harness_report_rows,
    rows_after_exit,
)
from faults.runner.manifest import (
    ManifestSchemaError,
    UnknownGuaranteeError,
    cell_kinds_by_cell,
    derive_cell_kind,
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
    run_environment_facts,
    write_run_report,
)
from faults.runner.resolve import (
    _TS_TEST_TITLE_RE,
    cargo_package_selector,
    ts_title_pattern,
    _extract_regex_titles,
    _pytest_node_matches,
    resolve_entries,
    strip_js_comments,
)
from faults.runner.safety import (
    DATABASE_PREFIX_ENV,
    FORBIDDEN_ENV_VARS,
    OPT_IN_ENV,
    PGBOUNCER_GATE_ENV,
    PGBOUNCER_TX_URL_ENV,
    TEST_DB_URL_ENV,
    InvalidDatabasePrefixError,
    MissingDatabaseUrlError,
    MissingOptInError,
    MissingPoolerUrlError,
    NonDisposableServerError,
    SafetyConfig,
    admin_postgres_url,
    evaluate_server_disposability,
    resolve_database_prefix,
    sanitized_subprocess_env,
    validate_execution_safety,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / 'faults' / 'manifest.toml'


def _sample_entry(
    *,
    cell: str = 'E3/fence-logic',
    guarantee: str = 'C20',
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

    # Each is a promise of spec/model/promises.toml.
    assert len(manifest.guarantees) == 123

    # Every cell in the matrix (298 distinct cells after retiring the 17
    # 0.8.2 rows L14, L18*, L23, L29-L35 and adding core baseline, task-path,
    # wake-up, lost-reply repeat, refused begin, rerun token, suspend race, timer, pooler scenario,
    # end write boundary, failover form, lost end, worker loss, lost connection and guarantees page proof cells), deriving each cell's
    # kind from every entry in that cell.
    cell_kind_by_cell = cell_kinds_by_cell(manifest.entries)

    assert len(cell_kind_by_cell) == 298
    kind_counts = Counter(cell_kind_by_cell.values())
    assert kind_counts[CellKind.ROW] == 88
    assert kind_counts[CellKind.ROW_CALIBRATION] == 3
    assert kind_counts[CellKind.LINK] == 207
    assert kind_counts[CellKind.SUITE_GAP] == 0
    assert kind_counts[CellKind.UNMAPPED] == 0

    # Cells that are fully LINK stay LINK; cells with any deferred missing
    # entry take the gap kind regardless of entry order.
    assert cell_kind_by_cell['L5/lock-fast'] is CellKind.LINK
    assert cell_kind_by_cell['L5/sql-faults'] is CellKind.LINK
    assert cell_kind_by_cell['L1/logic'] is CellKind.LINK
    assert cell_kind_by_cell['H2/detach'] is CellKind.LINK
    assert cell_kind_by_cell['P11/refusal'] is CellKind.LINK
    assert cell_kind_by_cell['X1/isolated'] is CellKind.LINK
    assert cell_kind_by_cell['R14/solo-probation-and-fresh-confirm'] is CellKind.LINK
    assert cell_kind_by_cell['R15/in-worker'] is CellKind.LINK
    assert cell_kind_by_cell['L11/parent-death'] is CellKind.LINK
    assert cell_kind_by_cell['O22p/commit-rollback'] is CellKind.LINK
    assert cell_kind_by_cell['C8/lost-begin-reply'] is CellKind.LINK
    assert cell_kind_by_cell['C20/live-output-chunk-fence'] is CellKind.LINK
    assert cell_kind_by_cell['O18p/app-outbox-relay-crash-recovery'] is CellKind.LINK
    assert cell_kind_by_cell['R08p/run-limit-concurrency-and-grow'] is CellKind.LINK
    assert cell_kind_by_cell['L2/kill-in-finalize'] is CellKind.ROW
    assert cell_kind_by_cell['G9/crash-while-draining'] is CellKind.LINK
    assert cell_kind_by_cell['D03p/wire-faults'] is CellKind.LINK
    assert cell_kind_by_cell['RR1/reply-reset'] is CellKind.ROW
    assert cell_kind_by_cell['S23/reset-after-commit'] is CellKind.ROW
    assert cell_kind_by_cell['R14/poison-task'] is CellKind.ROW
    assert cell_kind_by_cell['R28p/reconcile'] is CellKind.LINK
    assert cell_kind_by_cell['G4/reconcile'] is CellKind.LINK
    assert cell_kind_by_cell['R03p/lost-reply'] is CellKind.LINK
    assert cell_kind_by_cell['C16/per-mode'] is CellKind.LINK
    assert cell_kind_by_cell['R14p/lost-reply'] is CellKind.LINK
    assert cell_kind_by_cell['R38p/lost-reply'] is CellKind.LINK

    # Retired monolithic L1 id and retired 0.8.2 rows must not linger on any entry.
    assert all(e.id != 'L1' for e in manifest.entries)
    retired_prefixes = ('L14', 'L18', 'L23', 'L29', 'L30', 'L31', 'L32', 'L33', 'L34', 'L35')
    assert all(
        not any(e.id == r or e.id.startswith(f'{r}-') for r in retired_prefixes)
        for e in manifest.entries
    )
    # Retired entries are absent from the manifest. Their ids stay listed here so they cannot return:
    # the 0.8 crash-rule prose line of check (the static rule has a TypeScript unit test), the 0.8.2
    # onHandlerChildStart hook and handler child, three retired 0.8 Python test files, and four removed
    # 0.8 core module tests (worker::stop_bounds, the old connection_fit invalid-profile test, release_line_sql).
    retired_entry_ids = (
        'clients/typescript/tests/e2e/scenarios/test_ts_bug_check_cli_contract.test.ts',
        'clients/typescript/tests/e2e/cli_child_parts.test.ts::a throwing handler child start hook ends the handler child',
        'clients/typescript/tests/e2e/cli_child_parts.test.ts::a handler child start hook past its bound ends the handler child',
        'clients/python/tests/integration/test_task_history_terminalization_move.py::TestMissClassification::test_foreign_claim_is_a_lost_claim',
        'clients/python/tests/integration/test_task_history_terminalization_move.py::TestMissClassification::test_replay_is_already_applied_from_history',
        'clients/python/tests/integration/test_task_attempt_history.py::test_stale_cleanup_with_retry_policy_schedules_retry',
        'perennial-core --exact worker::stop_bounds::tests::stop_bounds_from_default_recovery_config_sum_every_phase',
        'perennial-core --exact worker::connection_fit::tests::invalid_profile_is_refused_before_querying_server',
        'perennial-core --exact sql_tests::release_line_sql::a_transition_waits_until_every_fence_caller_ended',
        'perennial-core --exact sql_tests::release_line_sql::single_session_cases',
    )
    assert all(not any(e.id == r for r in retired_entry_ids) for e in manifest.entries)
    lock_entries = [e for e in manifest.entries if e.cell == 'L4/lock']
    assert len(lock_entries) == 1
    assert lock_entries[0].id == 'L1-lock'


def test_every_guarantee_is_an_active_promise() -> None:
    manifest = load_manifest(MANIFEST_PATH)
    assert isinstance(manifest, Ok), manifest
    promises = tomllib.loads((REPO_ROOT / 'spec' / 'model' / 'promises.toml').read_text(encoding='utf-8'))['promises']
    active = {promise['id'] for promise in promises if promise['status'] != 'retired'}
    listed = set(manifest.value.guarantees)

    assert listed <= active
    assert listed == {entry.guarantee for entry in manifest.value.entries}
    assert [entry.cell for entry in manifest.value.entries if not entry.cell.startswith(f'{entry.guarantee}/')] == []


def test_derive_cell_kind_uses_every_entry() -> None:
    link_py = _sample_entry(
        cell='g/mixed',
        client=ClientKind.PYTHON,
        runner=RunnerKind.PYTEST,
        entry_id='clients/python/tests/unit/test_a.py::test_a',
        kind=CellKind.LINK,
    )
    link_ts = _sample_entry(
        cell='g/mixed',
        client=ClientKind.TYPESCRIPT,
        runner=RunnerKind.TS_E2E,
        entry_id='layer1-tasks::a test',
        kind=CellKind.LINK,
    )
    gap_rust = _sample_entry(
        cell='g/mixed',
        client=ClientKind.RUST,
        runner=RunnerKind.MISSING,
        entry_id='SUITE-GAP',
        kind=CellKind.SUITE_GAP,
    )
    unmapped_rust = _sample_entry(
        cell='g/mixed',
        client=ClientKind.RUST,
        runner=RunnerKind.MISSING,
        entry_id='UNMAPPED',
        kind=CellKind.UNMAPPED,
    )
    row_built = _sample_entry(
        cell='g/row',
        client=ClientKind.PYTHON,
        runner=RunnerKind.HARNESS_ROW,
        entry_id='L2',
        kind=CellKind.ROW,
    )
    row_planned = _sample_entry(
        cell='g/row',
        client=ClientKind.RUST,
        runner=RunnerKind.MISSING,
        entry_id='L37',
        kind=CellKind.ROW,
    )
    row_cal = _sample_entry(
        cell='g/cal',
        client=ClientKind.PYTHON,
        runner=RunnerKind.HARNESS_ROW,
        entry_id='L7',
        kind=CellKind.ROW_CALIBRATION,
    )

    # All runnable links -> LINK.
    assert derive_cell_kind((link_py, link_ts)) is CellKind.LINK

    # Mixed LINK + missing SUITE-GAP -> SUITE-GAP regardless of whether LINK appears first.
    assert derive_cell_kind((link_py, gap_rust, link_ts)) is CellKind.SUITE_GAP
    assert derive_cell_kind((gap_rust, link_py, link_ts)) is CellKind.SUITE_GAP

    # Mixed LINK + missing UNMAPPED -> UNMAPPED regardless of order (and UNMAPPED beats SUITE-GAP).
    assert derive_cell_kind((link_py, unmapped_rust)) is CellKind.UNMAPPED
    assert derive_cell_kind((link_py, gap_rust, unmapped_rust)) is CellKind.UNMAPPED

    # ROW and ROW (CALIBRATION) keep their row kind across built and planned row entries.
    assert derive_cell_kind((row_built,)) is CellKind.ROW
    assert derive_cell_kind((row_planned,)) is CellKind.ROW
    assert derive_cell_kind((row_built, row_planned)) is CellKind.ROW
    assert derive_cell_kind((row_cal,)) is CellKind.ROW_CALIBRATION

    # Empty or invalid combinations fail closed.
    with pytest.raises(ValueError, match='empty'):
        derive_cell_kind(())
    with pytest.raises(ValueError, match='cannot derive CellKind'):
        derive_cell_kind((link_py, row_built))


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

    core_only = select_entries(manifest, SelectClient(client=ClientKind.CORE))
    assert isinstance(core_only, Ok)
    assert core_only.value
    assert {e.client for e in core_only.value} == {ClientKind.CORE}

    scoped_core = select_entries(
        manifest,
        SelectGuarantee(guarantees=('L5',), client=ClientKind.CORE),
    )
    assert isinstance(scoped_core, Ok)
    assert scoped_core.value
    assert {e.client for e in scoped_core.value} == {ClientKind.CORE}
    assert {e.guarantee for e in scoped_core.value} == {'L5'}

    unknown = select_entries(manifest, SelectGuarantee(guarantees=('no-such-guarantee',)))
    assert isinstance(unknown, Err)
    assert isinstance(unknown.error, UnknownGuaranteeError)

    all_selected = select_entries(manifest, SelectAll())
    assert isinstance(all_selected, Ok)
    assert len(all_selected.value) == len(manifest.entries)

    # --all cannot be combined with --client or --guarantee
    assert run_cli(['--all', '--client', 'core'], repo_root=REPO_ROOT, env={}) == EXIT_USAGE_OR_REFUSED
    assert (
        run_cli(['--all', '--guarantee', 'L5'], repo_root=REPO_ROOT, env={})
        == EXIT_USAGE_OR_REFUSED
    )


def test_manifest_schema_rejects_invalid_shapes(tmp_path: Path) -> None:
    bad_cargo = tmp_path / 'bad_cargo.toml'
    bad_cargo.write_text(
        'version = 1\nguarantees = ["g1"]\n\n'
        '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "rust"\n'
        'runner = "cargo"\nid = "perennial-core missing_exact_flag"\n'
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

    link_missing = tmp_path / 'link_missing.toml'
    link_missing.write_text(
        'version = 1\nguarantees = ["g1"]\n\n'
        '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\n'
        'runner = "missing"\nid = "placeholder"\nrequires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    res3 = load_manifest(link_missing)
    assert isinstance(res3, Err)
    assert isinstance(res3.error, ManifestSchemaError)
    assert 'LINK' in res3.error.message and 'missing' in res3.error.message

    # Harness-row IDs allow optional single uppercase letter or hyphen-separated client/case suffix.
    for good_id in ('L39B', 'L37-rust-L2', 'L37-ts-L3-start'):
        good_row = tmp_path / f'good_row_{good_id}.toml'
        good_row.write_text(
            'version = 1\nguarantees = ["g1"]\n\n'
            '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\n'
            f'runner = "harness-row"\nid = "{good_id}"\nrequires = ["docker-toxiproxy"]\nkind = "ROW"\n',
            encoding='utf-8',
        )
        assert isinstance(load_manifest(good_row), Ok), good_id

    for bad_id in ('L', 'L39b', 'L39BC', 'L37-', 'L37--rust', 'B', 'B6-', 'C4'):
        bad_row = tmp_path / f'bad_row_{bad_id}.toml'
        bad_row.write_text(
            'version = 1\nguarantees = ["g1"]\n\n'
            '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\n'
            f'runner = "harness-row"\nid = "{bad_id}"\nrequires = ["docker-toxiproxy"]\nkind = "ROW"\n',
            encoding='utf-8',
        )
        res_bad = load_manifest(bad_row)
        assert isinstance(res_bad, Err), bad_id
        assert isinstance(res_bad.error, ManifestSchemaError)


_JUDGE_ROW_HEAD = (
    'version = 1\nguarantees = ["g1"]\n\n'
    '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\n'
)
_DOC_LIMIT = 'website/src/content/docs/workers/heartbeats-recovery.md#limits'


@pytest.mark.parametrize(
    ('body', 'error_part'),
    [
        ('runner = "harness-row"\nid = "L7"\nrequires = ["profile=default-bounds"]\n', 'must list fast_inconclusive_reasons'),
        ('runner = "harness-row"\nid = "L7"\nrequires = []\nfast_inconclusive_reasons = ["x"]\n', 'allowed only for runner="harness-row" with requires'),
        ('runner = "missing"\nid = "L7"\nrequires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["x"]\n', 'allowed only for runner="harness-row" with requires'),
        ('runner = "harness-row"\nid = "L7"\nrequires = ["profile=default-bounds"]\nfast_inconclusive_reasons = []\n', 'distinct verdict reason codes'),
        ('runner = "harness-row"\nid = "L7"\nrequires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["X Y"]\n', 'distinct verdict reason codes'),
        ('runner = "harness-row"\nid = "L7"\nrequires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["x", "x"]\n', 'distinct verdict reason codes'),
        ('runner = "harness-row"\nid = "L2"\nrequires = []\namber_allowed = true\n', 'needs doc_limit_ref'),
        (f'runner = "harness-row"\nid = "L2"\nrequires = []\ndoc_limit_ref = "{_DOC_LIMIT}"\n', 'must be a boolean'),
        (f'runner = "harness-row"\nid = "L2"\nrequires = []\namber_allowed = false\ndoc_limit_ref = "{_DOC_LIMIT}"\n', 'needs amber_allowed = true'),
        (f'runner = "pytest"\nid = "a.py::t"\nrequires = []\namber_allowed = true\ndoc_limit_ref = "{_DOC_LIMIT}"\n', 'allowed only for runner="harness-row"'),
    ],
)
def test_manifest_schema_rejects_a_malformed_judge_policy(tmp_path: Path, body: str, error_part: str) -> None:
    path = tmp_path / 'judge.toml'
    path.write_text(_JUDGE_ROW_HEAD + body + 'kind = "ROW"\n', encoding='utf-8')
    res = load_manifest(path)
    assert isinstance(res, Err)
    assert isinstance(res.error, ManifestSchemaError)
    assert error_part in res.error.message, res.error.message


@pytest.mark.parametrize(
    'body',
    [
        'runner = "harness-row"\nid = "L7"\nrequires = ["profile=default-bounds"]\nfast_inconclusive_reasons = ["a_b", "c"]\n',
        f'runner = "harness-row"\nid = "L2"\nrequires = []\namber_allowed = true\ndoc_limit_ref = "{_DOC_LIMIT}"\n',
        'runner = "harness-row"\nid = "L2"\nrequires = []\namber_allowed = false\n',
        'runner = "missing"\nid = "B1"\nrequires = ["profile=default-bounds"]\n',
    ],
)
def test_manifest_schema_accepts_a_judge_policy(tmp_path: Path, body: str) -> None:
    path = tmp_path / 'judge.toml'
    path.write_text(_JUDGE_ROW_HEAD + body + 'kind = "ROW"\n', encoding='utf-8')
    assert isinstance(load_manifest(path), Ok)


@pytest.mark.parametrize(('entry_id', 'loads'), [('a/test_b.py', True), ('a/test_b.py::test_c', True), ('a/test_b', False)])
def test_a_pytest_entry_names_a_test_or_a_whole_file(tmp_path: Path, entry_id: str, loads: bool) -> None:
    path = tmp_path / 'pytest.toml'
    path.write_text(_JUDGE_ROW_HEAD + f'runner = "pytest"\nid = "{entry_id}"\nrequires = []\nkind = "LINK"\n', encoding='utf-8')
    assert isinstance(load_manifest(path), Ok) is loads


def test_a_whole_file_resolves_only_when_the_file_has_a_test() -> None:
    collected = {'a/test_b.py::test_c[x]'}
    assert _pytest_node_matches('a/test_b.py', collected)
    assert _pytest_node_matches('a/test_b.py::test_c', collected)
    assert not _pytest_node_matches('a/test_b.py::test', collected)
    assert not _pytest_node_matches('a/test_other.py', collected)


def test_safety_requires_explicit_opt_in_and_strict_db_variables() -> None:
    db_entry = _sample_entry(requires=(Requirement.POSTGRES_CREATEDB,))
    pgb_entry = _sample_entry(
        cell='P12/smoke',
        guarantee='P12',
        requires=(Requirement.POSTGRES_CREATEDB, Requirement.PGBOUNCER),
    )

    # Refuses without opt-in even if DB URL is set
    no_opt = validate_execution_safety(
        [db_entry],
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/perennial'},
        opt_in_flag=False,
        require_pooler_if_selected=True,
    )
    assert isinstance(no_opt, Err)
    assert isinstance(no_opt.error, MissingOptInError)

    # Ignores DATABASE_URL, DB_PASSWORD, HORSES_E2E_DB_URL, PERENNIAL_TEST_DATABASE_URL_DIRECT
    forbidden_only_env = {
        OPT_IN_ENV: '1',
        'DATABASE_URL': 'postgresql://postgres:secret@localhost:5432/prod',
        'DB_PASSWORD': 'secret',
        'HORSES_E2E_DB_URL': 'postgresql://postgres:secret@localhost:5432/old',
        'PERENNIAL_TEST_DATABASE_URL_DIRECT': 'postgresql://postgres:secret@localhost:5432/old',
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
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/perennial'},
        opt_in_flag=True,
        require_pooler_if_selected=True,
    )
    assert isinstance(missing_pgb, Err)
    assert isinstance(missing_pgb.error, MissingPoolerUrlError)
    assert missing_pgb.error.variable == PGBOUNCER_TX_URL_ENV

    # Allows missing pooler URL when require_pooler_if_selected=False (--all)
    ok_all = validate_execution_safety(
        [pgb_entry],
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/perennial'},
        opt_in_flag=True,
        require_pooler_if_selected=False,
    )
    assert isinstance(ok_all, Ok)
    assert ok_all.value.pgbouncer_transaction_url is None

    # Sanitized subprocess env strips all forbidden variables AND strips the
    # PgBouncer gate/URL unless explicitly enabled for a PgBouncer entry.
    safety_both = SafetyConfig(
        test_database_url='postgresql://u:p@db:5432/perennial',
        pgbouncer_transaction_url='postgresql://u:p@pgb:6432/perennial',
        needs_postgres=True,
    )
    parent_with_leak = {
        **forbidden_only_env,
        PGBOUNCER_GATE_ENV: '1',
        PGBOUNCER_TX_URL_ENV: 'postgresql://u:p@pgb:6432/perennial',
        'PATH': '/usr/bin',
    }
    clean_default = sanitized_subprocess_env(
        parent_with_leak,
        safety_both,
        enable_pgbouncer_gate=False,
    )
    for var in FORBIDDEN_ENV_VARS:
        assert var not in clean_default
    assert PGBOUNCER_GATE_ENV not in clean_default
    assert PGBOUNCER_TX_URL_ENV not in clean_default
    assert clean_default[TEST_DB_URL_ENV] == 'postgresql://u:p@db:5432/perennial'

    clean_pgb = sanitized_subprocess_env(
        parent_with_leak,
        safety_both,
        enable_pgbouncer_gate=True,
    )
    for var in FORBIDDEN_ENV_VARS:
        if var == PGBOUNCER_GATE_ENV:
            continue
        assert var not in clean_pgb
    assert clean_pgb[TEST_DB_URL_ENV] == 'postgresql://u:p@db:5432/perennial'
    assert clean_pgb[PGBOUNCER_TX_URL_ENV] == 'postgresql://u:p@pgb:6432/perennial'
    assert clean_pgb[PGBOUNCER_GATE_ENV] == '1'

    # Even with enable_pgbouncer_gate=True, if no pooler URL is configured the gate stays unset.
    clean_pgb_no_url = sanitized_subprocess_env(
        parent_with_leak,
        SafetyConfig(test_database_url='postgresql://u:p@db:5432/perennial', pgbouncer_transaction_url=None),
        enable_pgbouncer_gate=True,
    )
    assert PGBOUNCER_GATE_ENV not in clean_pgb_no_url
    assert PGBOUNCER_TX_URL_ENV not in clean_pgb_no_url


def test_disposability_probe_and_prefix_validation(tmp_path: Path) -> None:
    assert resolve_database_prefix({}) == Ok('perennial_test_')
    assert resolve_database_prefix({DATABASE_PREFIX_ENV: 'ci_run_1_'}) == Ok('ci_run_1_')
    bad_prefix = resolve_database_prefix({DATABASE_PREFIX_ENV: 'NotValid'})
    assert isinstance(bad_prefix, Err)
    assert isinstance(bad_prefix.error, InvalidDatabasePrefixError)

    admin_url, label = admin_postgres_url('postgresql+psycopg://user:secret@db.internal:5433/appdb?sslmode=disable')
    assert admin_url == 'postgresql://user:secret@db.internal:5433/postgres?sslmode=disable'
    assert label == 'db.internal:5433'
    assert 'secret' not in label

    # Disposable server with only system DBs and prefix-matching DBs passes
    ok_disp = evaluate_server_disposability(
        ['postgres', 'template0', 'template1', 'perennial_test_abcdef01'],
        allowed_prefix='perennial_test_',
        server_label='db:5432',
    )
    assert isinstance(ok_disp, Ok)

    # Server holding any user/application database is refused
    bad_disp = evaluate_server_disposability(
        ['postgres', 'template0', 'template1', 'perennial_test_abcdef01', 'prod_orders', 'staging'],
        allowed_prefix='perennial_test_',
        server_label='db:5432',
    )
    assert isinstance(bad_disp, Err)
    assert isinstance(bad_disp.error, NonDisposableServerError)
    assert bad_disp.error.unexpected_databases == ('prod_orders', 'staging')

    # Custom prefix refuses databases from another prefix
    wrong_prefix = evaluate_server_disposability(
        ['postgres', 'template0', 'template1', 'perennial_test_other'],
        allowed_prefix='my_run_',
        server_label='db:5432',
    )
    assert isinstance(wrong_prefix, Err)
    assert isinstance(wrong_prefix.error, NonDisposableServerError)
    assert wrong_prefix.error.unexpected_databases == ('perennial_test_other',)

    # CLI refuses with exit 2 when disposability probe rejects the server
    db_manifest = tmp_path / 'db.toml'
    db_manifest.write_text(
        'version = 1\nguarantees = ["g1"]\n\n'
        '[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "python"\nrunner = "pytest"\n'
        'id = "clients/python/tests/unit/test_workflow_limits.py::TestNodeLimit::test_a_spec_over_the_limit_raises_hrs_038"\n'
        'requires = ["postgres-createdb"]\nkind = "LINK"\n',
        encoding='utf-8',
    )

    def _reject_probe(_url: str, _prefix: str, _root: Path) -> Err[NonDisposableServerError]:
        return Err(
            NonDisposableServerError(
                server_label='db:5432',
                unexpected_databases=('prod_db',),
                allowed_prefix='perennial_test_',
                message='non-disposable server: prod_db',
            ),
        )

    rc = run_cli(
        ['--all', '--i-understand-this-drops-databases', '--manifest', str(db_manifest)],
        repo_root=REPO_ROOT,
        env={TEST_DB_URL_ENV: 'postgresql://u:p@db:5432/postgres'},
        disposability_probe=_reject_probe,
    )
    assert rc == EXIT_USAGE_OR_REFUSED


def test_ts_resolver_ignores_commented_out_test_declarations(tmp_path: Path) -> None:
    ts_file = tmp_path / 'sample.ts'
    ts_file.write_text(
        '// test("commented line title", async () => {});\n'
        '/*\n'
        '  test("commented block title", async () => {});\n'
        '  it("commented unit title", () => {});\n'
        '*/\n'
        'const note = "not // a comment /* ok */";\n'
        'test("real e2e title", async () => {});\n'
        'it("real unit title", () => {});\n'
        'test(`a title made once per mode [${mode}]`, () => {});\n'
        'test(`${label} only`, () => {});\n',
        encoding='utf-8',
    )
    stripped = strip_js_comments(ts_file.read_text(encoding='utf-8'))
    assert 'commented line title' not in stripped
    assert 'commented block title' not in stripped
    assert 'not // a comment /* ok */' in stripped
    assert _extract_regex_titles(ts_file, _TS_TEST_TITLE_RE) == {
        'real e2e title',
        'real unit title',
        'a title made once per mode [${mode}]',
        'a title made once per mode',
        '${label} only',
    }


def test_missing_requirements_names_all_unmet_capabilities() -> None:
    caps = HostCapabilities(
        has_postgres_createdb=True,
        has_pgbouncer=False,
        has_docker_toxiproxy=False,
        profile='fast',
        has_virt=False,
        has_scale=False,
        has_native_addon=False,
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

    tier2_entry = _sample_entry(
        cell='P13/short-failover',
        guarantee='P13',
        runner=RunnerKind.HARNESS_ROW,
        entry_id='L24',
        requires=(Requirement.DOCKER_TIER2,),
        kind=CellKind.ROW,
    )
    assert missing_requirements_for(tier2_entry, caps) == ('docker-tier2',)
    caps_with_tier2 = HostCapabilities(
        has_postgres_createdb=True,
        has_pgbouncer=False,
        has_docker_toxiproxy=True,
        has_docker_tier2=True,
        profile='fast',
        has_virt=False,
        has_scale=False,
        has_native_addon=False,
        has_bun=False,
        has_cargo=True,
    )
    assert missing_requirements_for(tier2_entry, caps_with_tier2) == ()
    tier1_split, tier2_split = _split_harness_entries_by_tier([cal_entry, tier2_entry])
    assert [e.id for e in tier1_split] == ['L7']
    assert [e.id for e in tier2_split] == ['L24']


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
    assert cells[0].kind is CellKind.SUITE_GAP
    assert cells[0].verdict is Verdict.NOT_EXERCISED
    assert cells[1].kind is CellKind.ROW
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
            source={'core/a.rs': 'e69de29b'},
        ),
        results=results,
    )
    payload = json.loads(json_path.read_text(encoding='utf-8'))
    assert payload['run_id'] == 'run123'
    assert payload['source'] == {'core/a.rs': 'e69de29b'}
    assert 'ci_run_url' not in payload
    assert 'runner_image' not in payload
    assert 'postgres_version' not in payload
    assert 'build_kind' not in payload
    assert payload['git_sha'] == 'abc123def456'
    assert payload['guarantees'][0]['verdict'] == 'RED'
    assert payload['cells'][0]['kind'] == 'SUITE-GAP'
    assert payload['cells'][0]['verdict'] == 'NOT_EXERCISED'
    assert payload['cells'][1]['kind'] == 'ROW'
    md = md_path.read_text(encoding='utf-8')
    assert 'abc123def456' in md
    assert '`g1/c1`' in md
    assert '**RED**' in md


def test_run_environment_facts_and_report_record_ci_metadata(tmp_path: Path) -> None:
    assert run_environment_facts({}) == {
        'ci_run_url': '',
        'runner_image': '',
        'postgres_version': '',
        'build_kind': '',
    }
    facts = run_environment_facts(
        {
            'GITHUB_SERVER_URL': 'https://github.com',
            'GITHUB_REPOSITORY': 'suleymanozkeskin/perennial',
            'GITHUB_RUN_ID': '99',
            'ImageOS': 'ubuntu24',
            'ImageVersion': '20261201.1.0',
            'FAULT_POSTGRES_VERSION': '18.1',
            'FAULT_BUILD_KIND': 'release',
        },
    )
    assert facts == {
        'ci_run_url': 'https://github.com/suleymanozkeskin/perennial/actions/runs/99',
        'runner_image': 'ubuntu24 20261201.1.0',
        'postgres_version': '18.1',
        'build_kind': 'release',
    }
    override = run_environment_facts({'FAULT_CI_RUN_URL': 'https://ci/custom', 'RUNNER_IMAGE': 'custom-img'})
    assert override['ci_run_url'] == 'https://ci/custom'
    assert override['runner_image'] == 'custom-img'

    json_path, md_path = write_run_report(
        tmp_path,
        metadata=RunReportMetadata(
            run_id='run456',
            git_sha='abc123def456',
            selector='--all',
            profile='default-bounds',
            started_at='2027-01-02T00:00:00+00:00',
            finished_at='2027-01-02T00:01:00+00:00',
            source={},
            **facts,
        ),
        results=[],
    )
    payload = json.loads(json_path.read_text(encoding='utf-8'))
    assert payload['ci_run_url'] == facts['ci_run_url']
    assert payload['runner_image'] == facts['runner_image']
    assert payload['postgres_version'] == facts['postgres_version']
    assert payload['build_kind'] == facts['build_kind']
    md = md_path.read_text(encoding='utf-8')
    assert facts['ci_run_url'] in md
    assert facts['runner_image'] in md
    assert facts['postgres_version'] in md
    assert facts['build_kind'] in md


@pytest.mark.parametrize(
    ('body', 'verdict', 'kept'),
    [('assert False', Verdict.RED, True), ('pass', Verdict.GREEN, False), ('time.sleep(60)', Verdict.SETUP_FAILED, True)],
)
def test_the_report_keeps_the_full_output_of_a_test_that_did_not_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, body: str, verdict: Verdict, kept: bool,
) -> None:
    (tmp_path / 'clients/python').mkdir(parents=True)
    (tmp_path / 'clients/python/pyproject.toml').write_text('[tool.pytest.ini_options]\naddopts = "-s"\n', encoding='utf-8')
    (tmp_path / 'test_one.py').write_text(
        f"import time\n\ndef test_it():\n    print('the first line', flush=True)\n    print('x' * 5000, flush=True)\n    {body}\n",
        encoding='utf-8',
    )
    monkeypatch.setattr('faults.runner.execute.PYTEST_EXEC_TIMEOUT_S', 5)
    entry = ManifestEntry(
        cell='g1/c1', guarantee='g1', client=ClientKind.PYTHON, runner=RunnerKind.PYTEST, id='test_one.py::test_it',
        requires=(), kind=CellKind.LINK,
    )
    result = _run_pytest_entry(tmp_path, entry, env=dict(os.environ))
    assert result.verdict is verdict, result.detail
    json_path, _ = write_run_report(
        tmp_path / 'out',
        metadata=RunReportMetadata(
            run_id='r', git_sha='', selector='--all', profile='fast', started_at='', finished_at='', source={},
        ),
        results=[result],
    )
    (written,) = json.loads(json_path.read_text(encoding='utf-8'))['entries']
    assert 'output' not in written
    assert ('output_file' in written) is kept
    if kept:
        text = (json_path.parent / written['output_file']).read_text(encoding='utf-8')
        assert text.startswith('test_one.py::test_it\n')
        assert 'the first line' in text and 'x' * 5000 in text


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
        'id = "clients/typescript/tests/e2e/live_worker.test.ts::no such test title"\nrequires = ["postgres-createdb"]\nkind = "LINK"\n\n'
        '[[entry]]\n'
        'cell = "g1/ts-unit"\nguarantee = "g1"\nclient = "typescript"\nrunner = "ts-unit"\n'
        'id = "clients/typescript/tests/unit/seat_pool.test.ts::no such test title"\n'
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


def test_resolve_only_checks_cargo_entries_without_cargo(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A changed copy of the real manifest is refused, with the entry, the file and the cause, and no process starts."""

    def refuse_process(*_args: object, **_kwargs: object) -> None:
        raise AssertionError('the resolver started a process for a cargo entry')

    monkeypatch.setattr('faults.runner.resolve.subprocess.run', refuse_process)
    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok)
    entries = [entry for entry in loaded.value.entries if entry.runner is RunnerKind.CARGO]
    assert entries
    assert resolve_entries(REPO_ROOT, entries).unresolved == ()

    changed = [replace(entry, id=f'{entry.id}_gone') for entry in entries]
    report = resolve_entries(REPO_ROOT, changed)
    assert [entry.id for entry in report.unresolved] == [entry.id for entry in changed]
    assert all('.rs: ' in entry.reason for entry in report.unresolved)

    entry = entries[0]
    broken_manifest = tmp_path / 'broken.toml'
    broken_manifest.write_text(
        f'version = 1\nguarantees = ["g1"]\n\n[[entry]]\ncell = "g1/core"\nguarantee = "g1"\n'
        f'client = "core"\nrunner = "cargo"\nid = "{entry.id}_gone"\ncargo_target = "lib"\n'
        'requires = []\nkind = "LINK"\n',
        encoding='utf-8',
    )
    exit_code = run_cli(['--resolve-only', '--manifest', str(broken_manifest)], repo_root=REPO_ROOT, env={})
    assert exit_code == EXIT_FAILED
    output = ''.join(capsys.readouterr())
    assert f'{entry.id}_gone' in output
    assert 'function missing: core/src/' in output


def test_cli_refuses_execution_without_opt_in_and_allows_resolve_only_with_empty_env(
    tmp_path: Path,
) -> None:
    mini = tmp_path / 'mini.toml'
    mini.write_text(
        'version = 1\n'
        'guarantees = ["W5"]\n\n'
        '[[entry]]\n'
        'cell = "W5/depth-nodes"\nguarantee = "W5"\n'
        'client = "typescript"\nrunner = "ts-unit"\n'
        'id = "clients/typescript/tests/e2e/thread_seat_isolation_live.test.ts::a child of a CLI worker ends with its parent while a seat body runs"\n'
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
    assert _classify_pytest_output(0, '1 xfailed in 0.1s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(0, '1 xpassed in 0.1s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(0, '3 deselected in 0.1s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(0, 'no tests ran in 0.01s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(5, '3 deselected in 0.01s')[0] is Verdict.NOT_EXERCISED
    assert _classify_pytest_output(1, '1 failed in 0.2s')[0] is Verdict.RED
    assert _classify_pytest_output(4, 'ERROR collecting')[0] is Verdict.SETUP_FAILED

    assert _classify_cargo_output(0, 'test result: ok. 1 passed; 0 failed; 0 ignored;')[0] is Verdict.GREEN
    assert _classify_cargo_output(0, 'test result: ok. 0 passed; 0 failed; 1 ignored;')[0] is Verdict.NOT_EXERCISED
    assert _classify_cargo_output(101, 'test result: FAILED. 0 passed; 1 failed; 0 ignored;')[0] is Verdict.RED
    assert _classify_cargo_output(101, 'error[E0433]: failed to resolve')[0] is Verdict.SETUP_FAILED

    # TypeScript bun test classifier (unit and e2e bun runtime)
    assert (
        _classify_bun_test_output(
            0,
            '✓ the checks > a build with 10,001 nodes: WORKFLOW_TOO_MANY_NODES [2.2ms]\n 1 pass\n 0 fail\n',
            expected_title='a build with 10,001 nodes: WORKFLOW_TOO_MANY_NODES',
            label='bun test',
        )[0]
        is Verdict.GREEN
    )
    assert (
        _classify_bun_test_output(
            0,
            ' 0 pass\n 1 skip\n 0 fail\n',
            expected_title='a skipped test',
            label='bun test',
        )[0]
        is Verdict.NOT_EXERCISED
    )
    assert (
        _classify_bun_test_output(
            1,
            'error: regex "^foo$" matched 0 tests. Searched 1 file (skipping 29 tests)\n',
            expected_title='foo',
            label='bun test',
        )[0]
        is Verdict.NOT_EXERCISED
    )
    assert (
        _classify_bun_test_output(
            1,
            '✗ failing test [1.0ms]\n 0 pass\n 1 fail\n',
            expected_title='failing test',
            label='bun test',
        )[0]
        is Verdict.RED
    )

    # TypeScript node --test e2e classifier (including unmatched filter quirk where node reports pass=1 for file)
    node_matched = (
        '✔ the retry of a task runs with a greater token (1200.5ms)\n'
        'ℹ tests 1\nℹ pass 1\nℹ fail 0\nℹ skipped 0\n'
    )
    assert (
        _classify_ts_output(
            0,
            node_matched,
            runtime='node',
            expected_title='the retry of a task runs with a greater token',
            label='ts-e2e test file',
        )[0]
        is Verdict.GREEN
    )
    node_unmatched = (
        '✔ tests/e2e/layers/layer1-tasks.ts (130.0ms)\n'
        'ℹ tests 1\nℹ pass 1\nℹ fail 0\nℹ skipped 0\n'
    )
    assert (
        _classify_ts_output(
            0,
            node_unmatched,
            runtime='node',
            expected_title='the retry of a task runs with a greater token',
            label='ts-e2e test file',
        )[0]
        is Verdict.NOT_EXERCISED
    )
    node_skipped = (
        '− the retry of a task runs with a greater token (0.1ms) # SKIP\n'
        'ℹ tests 1\nℹ pass 0\nℹ fail 0\nℹ skipped 1\n'
    )
    assert (
        _classify_ts_output(
            0,
            node_skipped,
            runtime='node',
            expected_title='the retry of a task runs with a greater token',
            label='ts-e2e test file',
        )[0]
        is Verdict.NOT_EXERCISED
    )
    node_failed = (
        '✖ the retry of a task runs with a greater token (200.0ms)\n'
        'ℹ tests 1\nℹ pass 0\nℹ fail 1\n'
    )
    assert (
        _classify_ts_output(
            1,
            node_failed,
            runtime='node',
            expected_title='the retry of a task runs with a greater token',
            label='ts-e2e test file',
        )[0]
        is Verdict.RED
    )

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
            doc_limit_ref='website/src/content/docs/workers/heartbeats-recovery.md#stale-running-recovery',
        ),
    )
    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    parsed = parse_harness_report_rows(payload)
    assert 'L2' in parsed
    verdict, dur, summary, doc_ref = parsed['L2']
    assert verdict is Verdict.AMBER
    assert dur == 4.2
    assert summary == 'kill observed'
    assert doc_ref == 'website/src/content/docs/workers/heartbeats-recovery.md#stale-running-recovery'


def test_ts_resolver_reads_the_title_of_a_seat_test_on_the_next_line(tmp_path: Path) -> None:
    ts_file = tmp_path / 'seat.ts'
    ts_file.write_text(
        'function seatTest(name: string) { return name; }\n'
        '// seatTest("commented out title", "thread_profiles", async () => {});\n'
        'const helper = obj.seatTest("method call title");\n'
        'const assigned = seatTest("assigned call title");\n'
        'myseatTest("prefixed call title");\n'
        'seatTest(\n'
        '  "a title on its own line",\n'
        '  "thread_profiles",\n'
        '  async () => {},\n'
        ');\n'
        'seatTest("a title on the call line", "thread_profiles", async () => {});\n',
        encoding='utf-8',
    )
    assert _extract_regex_titles(ts_file, _TS_TEST_TITLE_RE) == {
        'a title on its own line',
        'a title on the call line',
    }


def test_harness_row_pytest_targets_preserve_node_ids_for_multi_row_files() -> None:
    row_markers = {
        'L37-rust-L2': {'faults/tier1/tests/test_l37_client_workers.py::test_l37_rust_l2'},
        'L37-ts-L2': {'faults/tier1/tests/test_l37_client_workers.py::test_l37_ts_l2'},
    }
    nodes, missing = _harness_row_pytest_targets(row_markers, ['L37-rust-L2', 'L99'])
    assert nodes == ['/workspace/faults/tier1/tests/test_l37_client_workers.py::test_l37_rust_l2']
    assert missing == {'L99'}


def test_harness_resolver_isolates_a_broken_file_from_healthy_files(tmp_path: Path) -> None:
    tests_dir = tmp_path / 'faults' / 'tier1' / 'tests'
    tests_dir.mkdir(parents=True)
    py_cfg = tmp_path / 'clients' / 'python'
    py_cfg.mkdir(parents=True)
    (py_cfg / 'pyproject.toml').write_text('[tool.pytest.ini_options]\n', encoding='utf-8')
    (tests_dir / 'test_good.py').write_text(
        'import pytest\n\n@pytest.mark.fault_row("L1-good")\ndef test_good():\n    pass\n',
        encoding='utf-8',
    )
    (tests_dir / 'test_bad.py').write_text(
        'import no_such_removed_module\nimport pytest\n\n'
        '@pytest.mark.fault_row("L2-bad")\ndef test_bad():\n    pass\n',
        encoding='utf-8',
    )
    manifest = tmp_path / 'manifest.toml'
    manifest.write_text(
        'version = 1\n'
        'guarantees = ["g1"]\n\n'
        '[[entry]]\n'
        'cell = "g1/good"\nguarantee = "g1"\nclient = "python"\nrunner = "harness-row"\n'
        'id = "L1-good"\nrequires = ["docker-toxiproxy"]\nkind = "ROW"\n\n'
        '[[entry]]\n'
        'cell = "g1/bad"\nguarantee = "g1"\nclient = "python"\nrunner = "harness-row"\n'
        'id = "L2-bad"\nrequires = ["docker-toxiproxy"]\nkind = "ROW"\n',
        encoding='utf-8',
    )
    loaded = load_manifest(manifest)
    assert isinstance(loaded, Ok)
    report = resolve_entries(tmp_path, loaded.value.entries)
    assert not report.ok
    assert [u.id for u in report.unresolved] == ['L2-bad']
    assert 'test_bad.py' in report.unresolved[0].reason


def test_a_title_per_mode_resolves_only_in_the_form_that_the_run_finds(tmp_path: Path) -> None:
    ts_file = tmp_path / 'modes.test.ts'
    ts_file.write_text('test(`good [${mode}]`, run);\ntest(`bad[${mode}]`, run);\n', encoding='utf-8')
    titles = _extract_regex_titles(ts_file, _TS_TEST_TITLE_RE)
    assert 'good' in titles
    assert 'bad' not in titles


def test_ts_title_pattern_makes_a_template_hole_match_anything_and_escapes_the_rest() -> None:
    pattern = ts_title_pattern('send, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form (a+b)')
    assert re.fullmatch(pattern, 'send, keyed, on the pg form (a+b)')
    assert not re.fullmatch(pattern, 'send, keyed, on the pg form (aab)')
    assert ts_title_pattern('plain title') == 'plain\\ title'


def test_resolve_ts_entries_refuses_unexpanded_template_title_and_matches_expanded_title(
    tmp_path: Path,
) -> None:
    from faults.runner.resolve import TS_TEMPLATE_TITLE_ERROR

    ts_file = tmp_path / 'clients' / 'typescript' / 'tests' / 'e2e' / 'sample.test.ts'
    ts_file.parent.mkdir(parents=True)
    ts_file.write_text(
        'test(`${label} stops the worker`, () => {});\n',
        encoding='utf-8',
    )
    manifest = tmp_path / 'manifest.toml'
    manifest.write_text(
        'version = 1\n'
        'guarantees = ["g1"]\n\n'
        '[[entry]]\n'
        'cell = "g1/raw"\nguarantee = "g1"\nclient = "typescript"\nrunner = "ts-e2e"\n'
        'id = "clients/typescript/tests/e2e/sample.test.ts::${label} stops the worker"\n'
        'requires = ["postgres-createdb"]\nkind = "LINK"\n\n'
        '[[entry]]\n'
        'cell = "g1/expanded"\nguarantee = "g1"\nclient = "typescript"\nrunner = "ts-e2e"\n'
        'id = "clients/typescript/tests/e2e/sample.test.ts::bad tz stops the worker"\n'
        'requires = ["postgres-createdb"]\nkind = "LINK"\n',
        encoding='utf-8',
    )
    loaded = load_manifest(manifest)
    assert isinstance(loaded, Ok)
    report = resolve_entries(tmp_path, loaded.value.entries)
    assert not report.ok
    assert [u.id for u in report.unresolved] == [
        'clients/typescript/tests/e2e/sample.test.ts::${label} stops the worker',
    ]
    assert TS_TEMPLATE_TITLE_ERROR in report.unresolved[0].reason
    assert '${' in report.unresolved[0].reason


def test_ts_test_command_selects_one_test_on_each_runtime() -> None:
    bun = _ts_test_command('bun', 'tests/e2e/a.test.ts', 'a title')
    assert bun[:3] == ['bun', 'test', 'tests/e2e/a.test.ts'] and '--timeout' in bun and bun[-2] == '-t'
    programs = 'tests/e2e/spec_programs_live.test.ts'
    assert _ts_test_command('bun', programs, 'a')[:5] == ['bun', 'test', '--preload', './tests/support/spec_programs_preload.ts', programs]
    node = _ts_test_command('node', 'tests/e2e/a.test.ts', 'a title')
    assert node[0] == 'node' and node[-1] == 'tests/e2e/a.test.ts' and '--test' in node
    with pytest.raises(ValueError, match='unknown TypeScript runtime'):
        _ts_test_command('deno', 'x.test.ts', 't')


def test_cargo_package_selector_names_a_workspace_member_or_a_manifest_outside_it() -> None:
    assert cargo_package_selector('perennial-core', None) == ['-p', 'perennial-core']
    assert cargo_package_selector('perennial-test-worker', 'clients/rust/tests/worker/Cargo.toml') == [
        '--manifest-path',
        'clients/rust/tests/worker/Cargo.toml',
    ]


@pytest.mark.parametrize(
    ('manifest_value', 'accepted'),
    [
        ('"clients/rust/tests/worker/Cargo.toml"', True),
        ('"/abs/Cargo.toml"', False),
        ('"../Cargo.toml"', False),
        ('"clients/rust/tests/worker/Cargo.lock"', False),
        ('""', False),
    ],
)
def test_cargo_manifest_is_a_relative_cargo_toml_path_and_only_for_the_cargo_runner(
    tmp_path: Path, manifest_value: str, accepted: bool
) -> None:
    base = (
        'version = 1\nguarantees = ["g1"]\n\n[[entry]]\ncell = "g1/a"\nguarantee = "g1"\nclient = "rust"\n'
        'id = "perennial-test-worker --exact t"\nrequires = []\nkind = "LINK"\n'
    )
    path = tmp_path / 'm.toml'
    path.write_text(base + f'runner = "cargo"\ncargo_manifest = {manifest_value}\n', encoding='utf-8')
    assert isinstance(load_manifest(path), Ok) is accepted
    path.write_text(
        base.replace('perennial-test-worker --exact t', 'a.py::t')
        + f'runner = "pytest"\ncargo_manifest = {manifest_value}\n',
        encoding='utf-8',
    )
    assert isinstance(load_manifest(path), Err)


def test_a_bun_pipe_line_and_a_template_title_count_as_a_passed_test() -> None:
    piped = (
        '(pass) seat workers on Bun > a child of a CLI worker ends with its parent [4659.41ms]\n'
        '(pass) send, keyed, on the pg form: a commit runs once, a rollback never exists [3.1ms]\n'
        '(pass) mod_01_a_page_that_kills_its_child [shared_async] [12.5ms]\n 3 pass\n 0 fail\n'
    )
    for title in (
        'a child of a CLI worker ends with its parent',
        'send, ${keyed ? "keyed" : "unkeyed"}, on the ${form} form: a commit runs once, a rollback never exists',
        'mod_01_a_page_that_kills_its_child',
    ):
        verdict, _ = _classify_bun_test_output(0, piped, expected_title=title, label='bun test')
        assert verdict is Verdict.GREEN, title


PASSED = (Verdict.GREEN, 1.0, 'all checks passed', None)
LIMITED = (Verdict.AMBER, 2.0, 'within its limit', 'website/src/content/docs/workers/heartbeats-recovery.md#the-reaper')
NOT_SET_UP = (Verdict.SETUP_FAILED, 0.0, 'no server', None)


def test_a_failed_row_leaves_the_passed_rows_of_its_batch_as_they_are() -> None:
    outcomes = {'L1': PASSED, 'L2': LIMITED, 'L3': NOT_SET_UP}

    settled = rows_after_exit(outcomes, {'L3': 'call: no server'}, exit_code=1, exit_note='exited 1')

    assert settled == outcomes


@pytest.mark.parametrize('passed', [PASSED, LIMITED], ids=['green', 'amber'])
def test_a_passed_row_is_in_doubt_when_its_own_test_failed(passed: tuple[Verdict, float, str, str | None]) -> None:
    settled = rows_after_exit({'L1': passed}, {'L1': 'teardown: worker still runs'}, exit_code=1, exit_note='exited 1')

    verdict, duration_s, summary, doc_ref = settled['L1']
    assert verdict is Verdict.INCONCLUSIVE
    assert (duration_s, doc_ref) == (passed[1], passed[3])
    assert summary == f'{passed[2]} | its test failed in teardown: worker still runs'


@pytest.mark.parametrize(
    ('exit_code', 'failed_tests'),
    [(1, {}), (2, {'L3': 'call: no server'}), (3, {'L3': 'call: no server'})],
    ids=['no failed test explains the exit', 'interrupted', 'internal error'],
)
def test_every_passed_row_is_in_doubt_when_the_exit_is_not_explained(exit_code: int, failed_tests: dict[str, str]) -> None:
    outcomes = {'L1': PASSED, 'L2': LIMITED, 'L3': NOT_SET_UP}

    settled = rows_after_exit(outcomes, failed_tests, exit_code=exit_code, exit_note='the run ended early')

    assert [settled[row][0] for row in ('L1', 'L2', 'L3')] == [
        Verdict.INCONCLUSIVE, Verdict.INCONCLUSIVE, Verdict.SETUP_FAILED,
    ]
    assert settled['L1'][2] == 'all checks passed | the run ended early'
    assert settled['L3'] == NOT_SET_UP


def test_a_run_that_exits_0_puts_no_row_in_doubt() -> None:
    assert rows_after_exit({'L1': PASSED}, {}, exit_code=0, exit_note='') == {'L1': PASSED}


def test_the_failed_tests_of_a_report_are_read_by_row(tmp_path: Path) -> None:
    from faults.tier1.harness.report import BaselineReporter, FailedRowTest

    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    reporter.record_failed_test(FailedRowTest(row='L1', phase='call', reason='no answer'))
    reporter.record_failed_test(FailedRowTest(row='L1', phase='teardown', reason='worker still runs'))
    reporter.record_failed_test(FailedRowTest(row='L2', phase='setup', reason='no server'))

    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    assert parse_failed_row_tests(payload) == {
        'L1': 'call: no answer; teardown: worker still runs',
        'L2': 'setup: no server',
    }
    assert parse_failed_row_tests({'rows': []}) == {}


@pytest.mark.parametrize('tier', ['tier1', 'tier2'])
def test_the_hook_names_a_passed_row_whose_clean_up_failed(
    tier: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from faults.tier1.harness.report import BaselineReporter, RowRecord
    from faults.tier1.harness.report import Verdict as HarnessVerdict

    conftest = importlib.import_module(f'faults.{tier}.tests.conftest')
    reporter = BaselineReporter(out_dir=tmp_path, profile='fast')
    reporter.record(
        RowRecord(
            row='L46', fault='failover', invariant='no loss', clients='Python', precondition='two servers',
            verdict=HarnessVerdict.GREEN, calibrated=False, summary='all checks passed', duration_s=1.0,
            invariants_ok=True, fault_proof='primary fenced',
        ),
    )
    monkeypatch.setattr(conftest, '_SESSION_REPORTER', reporter)
    monkeypatch.setattr(conftest, '_ACTIVE_ENV', None)
    item = SimpleNamespace(name='test_l46', iter_markers=lambda _name: [SimpleNamespace(args=('L46',))])
    phase = SimpleNamespace(when='teardown', failed=True, skipped=False, longrepr='E   RuntimeError: worker still runs')

    hook = conftest.pytest_runtest_makereport(item, None)
    next(hook)
    with pytest.raises(StopIteration):
        hook.send(SimpleNamespace(get_result=lambda: phase))

    payload = json.loads((tmp_path / 'report.json').read_text(encoding='utf-8'))
    failed_tests = parse_failed_row_tests(payload)
    assert failed_tests == {'L46': 'teardown: E   RuntimeError: worker still runs'}
    settled = rows_after_exit(parse_harness_report_rows(payload), failed_tests, exit_code=1, exit_note='exited 1')
    assert settled['L46'][0] is Verdict.INCONCLUSIVE
