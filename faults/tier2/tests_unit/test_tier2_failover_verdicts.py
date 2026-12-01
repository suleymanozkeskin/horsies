"""Unit tests for Tier 2 replication parsers, L24/L25 verdicts, Compose topology, CI, and manifest."""

from __future__ import annotations

import re
from dataclasses import replace
from pathlib import Path

import pytest

from faults.runner.manifest import load_manifest
from faults.runner.model import Ok, Requirement, RunnerKind
from faults.runner.resolve import _extract_fault_row_markers
from faults.tier1.app.config import LIVENESS_LOCK_LOST_EXIT_CODE
from faults.tier1.harness.report import Verdict
from faults.tier1.harness.verdicts import RecoveryEvidenceKind
from faults.tier2.harness.replication import (
    SYNC_STANDBY_APP_NAME,
    ReplicaStatus,
    SyncReplicationSnapshot,
    WorkerLivenessRow,
    all_workers_regained_new_generation,
    is_synchronous_primary_ready,
    liveness_by_worker_id,
    parse_replica_status_rows,
    parse_worker_liveness_rows,
)
from faults.tier2.harness.verdicts import (
    L24Observation,
    L25Observation,
    decide_l24_verdict,
    decide_l25_verdict,
)

REPO_ROOT = Path(__file__).resolve().parents[3]


def _clean_l24_obs() -> L24Observation:
    return L24Observation(
        expected_held_tasks=2,
        outage_tolerance_s=60.0,
        outage_lower_bound_s=44.75,
        regain_bound_s=95.0,
        actual_outage_s=45.12,
        pre_sync_primary_ready=True,
        pre_primary_timeline=1,
        pre_standby_in_recovery=True,
        pre_worker_lock_held=True,
        pre_reaper_lock_held=True,
        pre_worker_generation=1,
        pre_reaper_generation=2,
        pre_completed_task_ok=True,
        pre_keyed_send_ok=True,
        pre_completed_workflow_ok=True,
        held_tasks_started_before_fault=True,
        inflight_wf_step_a_started_before_fault=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted=True,
        post_standby_in_recovery=False,
        post_standby_timeline=2,
        proxies_disabled_during_outage=True,
        proxies_repointed_to_standby=True,
        metrics_scraped_during_outage=True,
        held_ends_observed_during_outage=3,
        expected_total_held_ends_during_outage=3,
        worker_stayed_running=True,
        worker_restart_count=0,
        reaper_stayed_running=True,
        reaper_restart_count=0,
        worker_regained_new_generation=True,
        reaper_regained_new_generation=True,
        post_worker_generation=3,
        post_reaper_generation=4,
        liveness_regain_elapsed_s=47.5,
        pre_completed_task_preserved=True,
        pre_keyed_send_preserved=True,
        pre_completed_workflow_preserved=True,
        held_tasks_completed_count=2,
        held_tasks_exact_result_count=2,
        held_tasks_single_attempt_count=2,
        held_tasks_worker_recorded_count=2,
        held_tasks_owner_gone_count=0,
        held_tasks_completed_before_restore_count=0,
        terminal_epochs_proven=True,
        inflight_wf_completed=True,
        inflight_wf_expected_nodes=4,
        inflight_wf_completed_nodes=4,
        inflight_wf_duplicate_node_runs=0,
        inflight_wf_join_output_exact=True,
        followup_healthcheck_ok=True,
    )


def _clean_l25_obs() -> L25Observation:
    return L25Observation(
        expected_held_tasks=2,
        regain_bound_s=95.0,
        owner_gone_span_s=110.0,
        exit_lower_bound_s=89.0,
        exit_upper_bound_s=97.75,
        actual_worker_outage_s=120.1,
        pre_sync_primary_ready=True,
        pre_primary_timeline=1,
        pre_standby_in_recovery=True,
        pre_worker_lock_held=True,
        pre_reaper_lock_held=True,
        pre_worker_generation=1,
        pre_reaper_generation=2,
        pre_completed_task_ok=True,
        pre_keyed_send_ok=True,
        held_tasks_started_before_fault=True,
        returning_markers_match_sent=True,
        primary_killed_fenced=True,
        primary_remained_fenced=True,
        standby_promoted=True,
        post_standby_in_recovery=False,
        post_standby_timeline=2,
        worker_proxies_disabled_during_outage=True,
        reaper_repointed_and_regained_lock=True,
        post_reaper_generation=3,
        metrics_scraped_before_exit=True,
        held_ends_before_exit=2,
        ended_bodies_count_before_exit=2,
        live_tasks_at_fault=2,
        worker_exited_during_fault=True,
        worker_exit_code=LIVENESS_LOCK_LOST_EXIT_CODE,
        worker_restart_count=0,
        time_to_worker_exit_s=91.4,
        pg_worker_exit_epoch=1_700_000_091.4,
        peer_recovered_while_worker_alive=False,
        recovered_before_exit_count=0,
        recovered_in_ambiguous_exit_slice_count=0,
        recovered_after_exit_count=2,
        terminal_epochs_proven=True,
        never_recovered_count=0,
        recovered_count=2,
        worker_crashed_count=2,
        single_attempt_tasks_count=2,
        recovery_recorded_tasks_count=2,
        owner_gone_evidence_count=2,
        owner_gone_lock_free_epochs_parsed_count=2,
        owner_gone_not_eligible_before_exit_count=2,
        owner_gone_terminal_after_span_count=2,
        beat_age_evidence_count=0,
        evidence_kinds=(RecoveryEvidenceKind.OWNER_GONE, RecoveryEvidenceKind.OWNER_GONE),
        pre_completed_task_preserved=True,
        pre_keyed_send_preserved=True,
        reaper_running_after=True,
        reaper_restart_count=0,
    )


def test_replication_parsers_and_sync_readiness_rules() -> None:
    rows = parse_replica_status_rows(
        [('pg_standby', 'streaming', 'sync', '0/3000148', '0/3000148', '0/3000148', '0/3000148')],
    )
    assert len(rows) == 1
    assert rows[0].application_name == SYNC_STANDBY_APP_NAME
    assert rows[0].sync_state == 'sync'

    with pytest.raises(ValueError, match='Expected 7 columns'):
        parse_replica_status_rows([('pg_standby', 'streaming')])

    ready = SyncReplicationSnapshot(
        in_recovery=False,
        timeline_id=1,
        fsync='on',
        synchronous_commit='on',
        synchronous_standby_names='FIRST 1 (pg_standby)',
        replicas=rows,
    )
    assert is_synchronous_primary_ready(ready)
    assert is_synchronous_primary_ready(replace(ready, synchronous_commit='remote_apply'))

    for bad_snap in (
        replace(ready, in_recovery=True),
        replace(ready, fsync='off'),
        replace(ready, synchronous_commit='local'),
        replace(ready, synchronous_standby_names=''),
        replace(
            ready,
            replicas=(ReplicaStatus('pg_standby', 'streaming', 'async', None, None, None, None),),
        ),
        replace(
            ready,
            replicas=(ReplicaStatus('pg_standby', 'catchup', 'sync', None, None, None, None),),
        ),
        replace(ready, replicas=()),
    ):
        assert not is_synchronous_primary_ready(bad_snap), bad_snap

    liveness_before = liveness_by_worker_id(
        parse_worker_liveness_rows([('w1', 1, True), ('w2', 2, True)]),
    )
    liveness_after = liveness_by_worker_id(
        parse_worker_liveness_rows([('w1', 3, True), ('w2', 4, True)]),
    )
    assert all_workers_regained_new_generation(
        liveness_before,
        liveness_after,
        expected_worker_ids=('w1', 'w2'),
    )
    assert not all_workers_regained_new_generation(
        liveness_before,
        liveness_by_worker_id((WorkerLivenessRow('w1', 1, True), WorkerLivenessRow('w2', 4, True))),
        expected_worker_ids=('w1', 'w2'),
    )
    assert not all_workers_regained_new_generation(
        liveness_before,
        liveness_by_worker_id((WorkerLivenessRow('w1', 3, False), WorkerLivenessRow('w2', 4, True))),
        expected_worker_ids=('w1', 'w2'),
    )
    assert not all_workers_regained_new_generation(
        liveness_before,
        liveness_after,
        expected_worker_ids=(),
    )
    with pytest.raises(ValueError, match='Expected integer generation'):
        parse_worker_liveness_rows([('w1', True, True)])


def test_decide_l24_verdict_all_paths_and_inconclusive_precedence() -> None:
    clean = _clean_l24_obs()
    dec = decide_l24_verdict(clean)
    assert dec.verdict is Verdict.GREEN
    assert 'timeline=1->2' in dec.fault_proof

    assert decide_l24_verdict(replace(clean, setup_failed=True)).verdict is Verdict.SETUP_FAILED
    assert decide_l24_verdict(replace(clean, post_fault_error='timeout')).verdict is Verdict.INCONCLUSIVE

    # INCONCLUSIVE checks strictly precede RED defects (even with worker_stayed_running=False).
    inconclusive_cases = [
        replace(clean, pre_sync_primary_ready=False, worker_stayed_running=False),
        replace(clean, pre_standby_in_recovery=False, worker_stayed_running=False),
        replace(clean, pre_worker_lock_held=False, worker_stayed_running=False),
        replace(clean, primary_killed_fenced=False, worker_stayed_running=False),
        replace(clean, standby_promoted=False, worker_stayed_running=False),
        replace(clean, post_standby_timeline=1, worker_stayed_running=False),
        replace(clean, proxies_disabled_during_outage=False, worker_stayed_running=False),
        replace(clean, held_ends_observed_during_outage=2, worker_stayed_running=False),
        replace(clean, actual_outage_s=61.0, worker_stayed_running=False),
        replace(clean, actual_outage_s=10.0, worker_stayed_running=False),
        replace(clean, terminal_epochs_proven=False, worker_stayed_running=False),
    ]
    for obs in inconclusive_cases:
        out = decide_l24_verdict(obs)
        assert out.verdict is Verdict.INCONCLUSIVE, obs
        assert out.fault_proof == ''

    # RED product defects once fault proof holds.
    red_cases = [
        replace(clean, primary_remained_fenced=False),
        replace(clean, worker_stayed_running=False),
        replace(clean, worker_restart_count=1),
        replace(clean, reaper_stayed_running=False),
        replace(clean, worker_regained_new_generation=False),
        replace(clean, reaper_regained_new_generation=False),
        replace(clean, liveness_regain_elapsed_s=96.0),
        replace(clean, pre_completed_task_preserved=False),
        replace(clean, pre_keyed_send_preserved=False),
        replace(clean, pre_completed_workflow_preserved=False),
        replace(clean, held_tasks_completed_count=1),
        replace(clean, held_tasks_owner_gone_count=1),
        replace(clean, held_tasks_completed_before_restore_count=1),
        replace(clean, inflight_wf_completed=False),
        replace(clean, inflight_wf_duplicate_node_runs=1),
        replace(clean, inflight_wf_join_output_exact=False),
        replace(clean, followup_healthcheck_ok=False),
    ]
    for obs in red_cases:
        out = decide_l24_verdict(obs)
        assert out.verdict is Verdict.RED, obs
        assert out.fault_proof


def test_decide_l25_verdict_all_paths_and_inconclusive_precedence() -> None:
    clean = _clean_l25_obs()
    dec = decide_l25_verdict(clean)
    assert dec.verdict is Verdict.GREEN
    assert 'exit=79@91.4s' in dec.fault_proof

    assert decide_l25_verdict(replace(clean, setup_failed=True)).verdict is Verdict.SETUP_FAILED
    assert decide_l25_verdict(replace(clean, post_fault_error='boom')).verdict is Verdict.INCONCLUSIVE

    # INCONCLUSIVE checks strictly precede RED defects (even with worker_exit_code=77).
    inconclusive_cases = [
        replace(clean, pre_sync_primary_ready=False, worker_exit_code=77),
        replace(clean, primary_killed_fenced=False, worker_exit_code=77),
        replace(clean, standby_promoted=False, worker_exit_code=77),
        replace(clean, reaper_repointed_and_regained_lock=False, worker_exit_code=77),
        replace(clean, actual_worker_outage_s=90.0, worker_exit_code=77),
        replace(clean, held_ends_before_exit=1, worker_exit_code=77),
        replace(clean, ended_bodies_count_before_exit=1, worker_exit_code=77),
        replace(clean, live_tasks_at_fault=3, worker_exit_code=77),
        replace(clean, recovered_in_ambiguous_exit_slice_count=1, worker_exit_code=77),
        replace(clean, owner_gone_lock_free_epochs_parsed_count=1, worker_exit_code=77),
    ]
    for obs in inconclusive_cases:
        out = decide_l25_verdict(obs)
        assert out.verdict is Verdict.INCONCLUSIVE, obs
        assert out.fault_proof == ''

    # RED product defects once fault proof holds.
    red_cases = [
        replace(clean, primary_remained_fenced=False),
        replace(clean, pre_completed_task_preserved=False),
        replace(clean, pre_keyed_send_preserved=False),
        replace(clean, worker_exited_during_fault=False),
        replace(clean, worker_exit_code=77),
        replace(clean, worker_restart_count=1),
        replace(clean, time_to_worker_exit_s=80.0),
        replace(clean, time_to_worker_exit_s=105.0),
        replace(clean, reaper_running_after=False),
        replace(clean, peer_recovered_while_worker_alive=True),
        replace(clean, recovered_before_exit_count=1),
        replace(clean, never_recovered_count=1),
        replace(clean, beat_age_evidence_count=1),
        replace(clean, owner_gone_evidence_count=1),
        replace(clean, owner_gone_not_eligible_before_exit_count=1),
        replace(clean, owner_gone_terminal_after_span_count=1),
        replace(clean, recovered_after_exit_count=1),
    ]
    for obs in red_cases:
        out = decide_l25_verdict(obs)
        assert out.verdict is Verdict.RED, obs
        assert out.fault_proof


def test_tier2_compose_workflow_and_manifest_contracts() -> None:
    compose_path = REPO_ROOT / 'faults' / 'tier2' / 'compose.yaml'
    compose_text = compose_path.read_text(encoding='utf-8')
    assert not re.search(r'^\s*ports\s*:', compose_text, re.MULTILINE), (
        'faults/tier2/compose.yaml must declare zero host port bindings'
    )
    assert 'fsync=on' in compose_text
    assert 'synchronous_commit=on' in compose_text
    assert 'pg_isready -h 127.0.0.1 -p 5432' in compose_text
    assert 'profiles: ["pooler"]' in compose_text

    primary_init_text = (REPO_ROOT / 'faults' / 'tier2' / 'postgres' / 'primary-init.sh').read_text(
        encoding='utf-8',
    )
    assert "synchronous_standby_names = 'FIRST 1 (pg_standby)'" in primary_init_text

    wf_path = REPO_ROOT / '.github' / 'workflows' / 'group-verify.yml'
    if wf_path.is_file():
        wf_text = wf_path.read_text(encoding='utf-8')
        assert 'fault_tier2_rows:' in wf_text
        assert 'fault_tier2_profile:' in wf_text
        assert 'fault_tier2_assert_all_green:' in wf_text
        assert 'only_fault_tier2:' in wf_text
        assert 'if: ${{ !inputs.only_fault_tier2 }}' in wf_text
        assert "if: ${{ inputs.fault_tier2_rows != '' }}" in wf_text
        assert 'docker compose -f faults/tier2/compose.yaml down -v --remove-orphans' in wf_text

    loaded = load_manifest(REPO_ROOT / 'faults' / 'manifest.toml')
    assert isinstance(loaded, Ok), loaded
    l24_l25_entries = [e for e in loaded.value.entries if e.id in ('L24', 'L25')]
    assert len(l24_l25_entries) == 5
    for entry in l24_l25_entries:
        assert entry.runner is RunnerKind.HARNESS_ROW
        assert entry.requires == (Requirement.DOCKER_TIER2,)

    markers = _extract_fault_row_markers(REPO_ROOT)
    assert 'L24' in markers
    assert 'L25' in markers


def test_promote_standby_flushes_checkpoint_before_reading_timeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import faults.tier2.harness.replication as repl_mod

    executed_sql: list[str] = []
    checkpoint_done = False

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, sql: str, params: object = None) -> None:
            nonlocal checkpoint_done
            executed_sql.append(sql)
            if sql.strip().upper() == 'CHECKPOINT':
                checkpoint_done = True

        def fetchone(self) -> tuple[object, ...]:
            return (True,)

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    def _fake_connect(db_url: str, **kwargs: object) -> _FakeConn:
        assert db_url == 'postgresql://standby/test'
        assert kwargs.get('autocommit') is True
        return _FakeConn()

    def _fake_role_and_timeline(db_url: str) -> tuple[bool, int]:
        assert db_url == 'postgresql://standby/test'
        # Before CHECKPOINT, pg_control_checkpoint() still reports timeline 1;
        # after CHECKPOINT, pg_control reports promoted timeline 2.
        return (False, 2 if checkpoint_done else 1)

    monkeypatch.setattr(repl_mod.psycopg, 'connect', _fake_connect)
    monkeypatch.setattr(repl_mod, 'fetch_node_role_and_timeline', _fake_role_and_timeline)

    promoted, timeline = repl_mod.promote_standby('postgresql://standby/test', wait_seconds=5, poll_s=0.01)
    assert promoted is True
    assert timeline == 2
    assert any('pg_promote' in sql for sql in executed_sql)
    assert any(sql.strip().upper() == 'CHECKPOINT' for sql in executed_sql)

    conftest_text = (REPO_ROOT / 'faults' / 'tier2' / 'tests' / 'conftest.py').read_text(
        encoding='utf-8',
    )
    assert 'reporter.flush()' in conftest_text
    assert 'write_reports' not in conftest_text
