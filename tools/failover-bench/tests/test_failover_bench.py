"""Unit tests for the PostgreSQL failover measurement harness.

Tests pure logic without Docker or PostgreSQL:
- Netlink nf_tables batch encoding/decoding for silent IPv4 packet drops.
- Open-loop Poisson schedule generation and 128-byte deterministic step payloads.
- All four benchmark metrics: t_accept (by start and by end), not acknowledged (>60 s),
  not executed (>30 min), completion p99, horsies share, missing acked check, per-second
  backlog, and generator validity (lag <= 100 ms, CPU <= 80%).
- Directory analysis round trip and Markdown table rendering.
- Multi-host URL construction and cpuset parsing.
"""

from __future__ import annotations

import json
import struct
import sys
from pathlib import Path

import pytest

BENCH_ROOT = Path(__file__).resolve().parent.parent
if str(BENCH_ROOT) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT))

from failover_bench.analyze import (  # noqa: E402
    analyze_run_dir,
    analyze_stream,
    compute_accepting_again,
    evaluate_validity,
    format_suite_markdown,
    percentile,
)
from failover_bench.cluster import build_multi_host_url, build_single_host_url  # noqa: E402
from failover_bench.net_blackhole import (  # noqa: E402
    NFNL_MSG_BATCH_BEGIN,
    NFNL_MSG_BATCH_END,
    NFNL_SUBSYS_NFTABLES,
    NFPROTO_IPV4,
    NFT_MSG_DELTABLE,
    NFT_MSG_GETTABLE,
    NFT_MSG_NEWCHAIN,
    NFT_MSG_NEWTABLE,
    NLM_F_ACK,
    NLM_F_REQUEST,
    SilentCutBroken,
    SilentCutProven,
    build_nft_cut_batch,
    build_nft_get_table,
    build_nft_restore_batch,
    parse_netlink_messages,
    probe_tcp_silent,
)
from failover_bench.types import (  # noqa: E402
    STEP_PAYLOAD_BYTES,
    AttemptOutcomeKind,
    AttemptRecord,
    CpuLayout,
    DbRunOutcome,
    GeneratorCpuSample,
    NeverRecovered,
    RecoveredAt,
    ScenarioKind,
    StreamKind,
    ValidRun,
    VoidRun,
    WorkloadKind,
    count_cpuset_cpus,
    rehearsal_timings,
    standard_timings,
)


def _attempt(
    req_id: str,
    *,
    stream: StreamKind = StreamKind.DURABLE,
    attempt: int = 1,
    scheduled_mono: float,
    started_mono: float | None = None,
    ended_mono: float | None = None,
    send_lag_ms: float = 1.0,
    outcome: AttemptOutcomeKind = AttemptOutcomeKind.ACCEPTED,
    reason_code: str = '',
    run_uuid: str = '',
) -> AttemptRecord:
    s_mono = scheduled_mono if started_mono is None else started_mono
    e_mono = (s_mono + 0.01) if ended_mono is None else ended_mono
    return AttemptRecord(
        stream=stream,
        req_id=req_id,
        attempt=attempt,
        scheduled_wall=1_700_000_000.0 + scheduled_mono,
        scheduled_mono=scheduled_mono,
        started_mono=s_mono,
        ended_mono=e_mono,
        send_lag_ms=send_lag_ms,
        outcome=outcome,
        reason_code=reason_code,
        run_uuid=run_uuid,
    )


def test_netlink_cut_and_restore_batches_encode_expected_messages() -> None:
    cut_bytes, cut_seqs = build_nft_cut_batch('test_drop')
    # Only inner NEWTABLE/NEWCHAIN messages carry NLM_F_ACK; BATCH_BEGIN/END never do.
    assert cut_seqs == (2, 3, 4)
    msgs = parse_netlink_messages(cut_bytes)
    assert len(msgs) == 5
    types = [m[0] for m in msgs]
    assert types == [
        NFNL_MSG_BATCH_BEGIN,
        (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_NEWTABLE,
        (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_NEWCHAIN,
        (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_NEWCHAIN,
        NFNL_MSG_BATCH_END,
    ]
    assert msgs[0][1] == NLM_F_REQUEST
    assert msgs[4][1] == NLM_F_REQUEST
    for msg in msgs[1:4]:
        assert (msg[1] & NLM_F_ACK) == NLM_F_ACK
        family, version, _res_id = struct.unpack_from('!BBH', msg[3], 0)
        assert family == NFPROTO_IPV4
        assert version == 0

    restore_bytes, restore_seqs = build_nft_restore_batch('test_drop')
    assert restore_seqs == (2,)
    restore_msgs = parse_netlink_messages(restore_bytes)
    assert [m[0] for m in restore_msgs] == [
        NFNL_MSG_BATCH_BEGIN,
        (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_DELTABLE,
        NFNL_MSG_BATCH_END,
    ]
    assert restore_msgs[0][1] == NLM_F_REQUEST
    assert restore_msgs[2][1] == NLM_F_REQUEST
    assert (restore_msgs[1][1] & NLM_F_ACK) == NLM_F_ACK

    get_bytes = build_nft_get_table('test_drop', seq=77)
    get_msgs = parse_netlink_messages(get_bytes)
    assert len(get_msgs) == 1
    assert get_msgs[0][0] == (NFNL_SUBSYS_NFTABLES << 8) | NFT_MSG_GETTABLE
    assert get_msgs[0][2] == 77


def test_probe_tcp_silent_classifies_timeout_refused_and_connect() -> None:
    def _raise_timeout(_addr: tuple[str, int], _timeout: float) -> object:
        raise TimeoutError('timed out')

    def _raise_refused(_addr: tuple[str, int], _timeout: float) -> object:
        raise ConnectionRefusedError('connection refused')

    class _DummySock:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    sock = _DummySock()

    proven = probe_tcp_silent('pg-primary', 5432, timeout_s=1.0, connector=_raise_timeout)
    assert isinstance(proven, SilentCutProven)

    refused = probe_tcp_silent('pg-primary', 5432, timeout_s=1.0, connector=_raise_refused)
    assert isinstance(refused, SilentCutBroken)
    assert 'ConnectionRefusedError' in refused.cause

    connected = probe_tcp_silent('pg-primary', 5432, timeout_s=1.0, connector=lambda _a, _t: sock)
    assert isinstance(connected, SilentCutBroken)
    assert sock.closed is True


def test_cpuset_and_urls_and_timings() -> None:
    assert count_cpuset_cpus('0-2') == 3
    assert count_cpuset_cpus('14-15') == 2
    assert count_cpuset_cpus('0,2-3,7') == 4
    with pytest.raises(ValueError):
        count_cpuset_cpus('5-2')

    layout = CpuLayout(primary='0-2', standby='3-5', workers=('6-7', '8-9', '10-11', '12-13'), generator='14-15')
    assert layout.generator_cpu_count() == 2

    url = build_multi_host_url(app_name='failover_w1', connect_timeout_s=5)
    assert 'pg-primary:5432,pg-standby:5432' in url
    assert 'target_session_attrs=read-write' in url
    assert 'connect_timeout=5' in url
    assert 'pg-standby:5432' in build_single_host_url('pg-standby', app_name='admin')

    short_t = standard_timings(ScenarioKind.SHORT_CUT, promotion_delay_s=30.0)
    perm_t = standard_timings(ScenarioKind.PERMANENT_CUT, promotion_delay_s=30.0)
    assert short_t.total_load_s == 1080.0
    assert perm_t.total_load_s == 1500.0
    assert rehearsal_timings(ScenarioKind.SHORT_CUT).total_load_s == 300.0
    assert rehearsal_timings(ScenarioKind.PERMANENT_CUT).total_load_s == 300.0


def test_compute_accepting_again_finds_first_30s_clean_window() -> None:
    t_cut = 100.0
    attempts: list[AttemptRecord] = [
        # Pre-cut successes
        _attempt('pre-1', scheduled_mono=50.0, run_uuid='u0'),
        # Failures after cut at +5 s and +35 s
        _attempt('f1', scheduled_mono=105.0, started_mono=105.0, ended_mono=115.0, outcome=AttemptOutcomeKind.NOT_ACCEPTED),
        _attempt('f2', scheduled_mono=135.0, started_mono=135.0, ended_mono=145.0, outcome=AttemptOutcomeKind.MAYBE_ACCEPTED),
    ]
    # Clean accepted stream from 136 s to 200 s
    for sec in range(136, 201):
        attempts.append(_attempt(f'ok-{sec}', scheduled_mono=float(sec), started_mono=float(sec), ended_mono=float(sec) + 0.02, run_uuid=f'u-{sec}'))

    by_start = compute_accepting_again(attempts, t_cut_mono=t_cut, t_load_end_mono=200.0, use_end_time=False)
    assert isinstance(by_start, RecoveredAt)
    assert by_start.seconds_after_cut == pytest.approx(36.0, abs=0.01)

    by_end = compute_accepting_again(attempts, t_cut_mono=t_cut, t_load_end_mono=200.0, use_end_time=True)
    assert isinstance(by_end, RecoveredAt)
    assert by_end.seconds_after_cut == pytest.approx(45.02, abs=0.01)

    # A silent blackout with no accepted attempts during the gap must NOT count as recovered.
    blackout_attempts = [
        _attempt('f1', scheduled_mono=105.0, started_mono=105.0, ended_mono=105.5, outcome=AttemptOutcomeKind.NOT_ACCEPTED),
        _attempt('ok-140', scheduled_mono=140.0, started_mono=140.0, ended_mono=140.02, run_uuid='u-140'),
    ]
    blackout_rec = compute_accepting_again(blackout_attempts, t_cut_mono=100.0, t_load_end_mono=180.0)
    assert isinstance(blackout_rec, RecoveredAt)
    assert blackout_rec.seconds_after_cut == pytest.approx(40.0, abs=0.01)

    # When failures occur every 20 s until load end, no 30 s clean window exists.
    failing_attempts = [
        _attempt(f'fail-{i}', scheduled_mono=100.0 + i * 20.0, outcome=AttemptOutcomeKind.NOT_ACCEPTED)
        for i in range(6)
    ]
    failing_attempts.append(_attempt('one-ok', scheduled_mono=110.0, run_uuid='u-ok'))
    never = compute_accepting_again(failing_attempts, t_cut_mono=100.0, t_load_end_mono=205.0)
    assert isinstance(never, NeverRecovered)


def test_analyze_stream_metrics_and_validity_rules() -> None:
    base_wall = 1_700_000_000.0
    t_cut = 10.0
    t_promo_end = 40.5
    attempts = [
        # r1: accepted fast, completed in 0.25 s
        _attempt('r1', scheduled_mono=5.0, started_mono=5.002, ended_mono=5.02, send_lag_ms=2.0, run_uuid='uuid-1'),
        # r2: failed attempt 1 at cut, accepted on attempt 2 at +42 s (within 60 s), completed at +50 s
        _attempt('r2', attempt=1, scheduled_mono=12.0, started_mono=12.005, ended_mono=22.0, send_lag_ms=5.0, outcome=AttemptOutcomeKind.NOT_ACCEPTED),
        _attempt('r2', attempt=2, scheduled_mono=12.0, started_mono=42.0, ended_mono=42.5, send_lag_ms=0.0, outcome=AttemptOutcomeKind.ACCEPTED, run_uuid='uuid-2'),
        # r3: never acknowledged within 60 s, but MaybeStarted committed in DB and executed at +65 s
        _attempt('r3', attempt=1, scheduled_mono=15.0, started_mono=15.003, ended_mono=25.0, send_lag_ms=3.0, outcome=AttemptOutcomeKind.MAYBE_ACCEPTED, run_uuid='uuid-3'),
        # r4: acknowledged, but missing from DB -> must count as missing_after_failover and not_executed
        _attempt('r4', scheduled_mono=50.0, started_mono=50.001, ended_mono=50.02, send_lag_ms=1.0, run_uuid='uuid-4'),
        # r5: clean post-recovery accepted + completed
        _attempt('r5', scheduled_mono=60.0, started_mono=60.001, ended_mono=60.02, send_lag_ms=1.0, run_uuid='uuid-5'),
    ]
    db_outcomes = {
        'uuid-1': DbRunOutcome('uuid-1', True, 'COMPLETED', base_wall + 5.02, base_wall + 5.25),
        'uuid-2': DbRunOutcome('uuid-2', True, 'COMPLETED', base_wall + 42.5, base_wall + 50.0),
        'uuid-3': DbRunOutcome('uuid-3', True, 'COMPLETED', base_wall + 25.0, base_wall + 80.0),
        'uuid-5': DbRunOutcome('uuid-5', True, 'COMPLETED', base_wall + 60.02, base_wall + 60.30),
    }
    m = analyze_stream(
        stream=StreamKind.DURABLE,
        attempts=attempts,
        db_outcomes=db_outcomes,
        t_start_mono=0.0,
        t_start_wall=base_wall,
        t_load_end_mono=100.0,
        t_cut_mono=t_cut,
        t_promote_end_mono=t_promo_end,
    )
    assert m.offered_count == 5
    assert m.acknowledged_count == 4
    assert m.not_acknowledged_count == 1
    assert m.executed_count == 4
    assert m.not_executed_count == 1
    assert m.acknowledged_missing_after_failover == 1
    assert isinstance(m.accepting_again_by_start, RecoveredAt)
    assert m.accepting_again_by_start.seconds_after_cut == pytest.approx(32.0, abs=0.01)
    assert m.completion_max_s == pytest.approx(65.0, abs=0.01)

    valid = evaluate_validity(
        durable_p99_lag_ms=12.5,
        task_p99_lag_ms=8.0,
        cpu_samples=[GeneratorCpuSample(ts_mono=1.0, process_cpu_pct=35.0, main_thread_cpu_pct=40.0, inflight_requests=10)],
    )
    assert isinstance(valid, ValidRun)

    void = evaluate_validity(
        durable_p99_lag_ms=125.0,
        task_p99_lag_ms=5.0,
        cpu_samples=[GeneratorCpuSample(ts_mono=1.0, process_cpu_pct=85.5, main_thread_cpu_pct=90.0, inflight_requests=200)],
    )
    assert isinstance(void, VoidRun)
    assert len(void.reasons) == 2


def test_analyze_run_dir_round_trip_and_markdown(tmp_path: Path) -> None:
    base_wall = 1_700_000_000.0
    (tmp_path / 'generator_meta.json').write_text(
        json.dumps(
            {
                't_start_mono': 100.0,
                't_start_wall': base_wall,
                't_offers_done_mono': 200.0,
                't_offers_done_wall': base_wall + 100.0,
            },
        ),
        encoding='utf-8',
    )
    (tmp_path / 'meta.json').write_text(
        json.dumps(
            {
                'run_name': 'unit-short-cut',
                'workload': WorkloadKind.SEQ_10.value,
                'scenario': ScenarioKind.SHORT_CUT.value,
                'durable_rps': 25.0,
                'task_rps': 20.0,
                'promotion_delay_s': 30.0,
                'pre_timeline': 1,
                'post_timeline': 2,
                't_cut_mono': 120.0,
                't_promote_end_mono': 150.4,
                't_standby_rejoined_mono': 170.0,
                'worker_restarts_by_service': {'worker-1': 0, 'worker-2': 1},
                'db_facts': {
                    'workflow_steps_retried': 3,
                    'workflow_step_superseded_attempts': 3,
                    'plain_tasks_retried': 1,
                    'plain_task_superseded_attempts': 1,
                    'drain_releases': 0,
                    'quarantined_workflows': 0,
                    'failed_workflows': 0,
                },
                'invariants_ok': True,
                'invariant_violations': [],
            },
        ),
        encoding='utf-8',
    )
    attempt_rows = [
        {
            'stream': 'durable',
            'req_id': 'd1',
            'attempt': 1,
            'scheduled_wall': base_wall + 10.0,
            'scheduled_mono': 110.0,
            'started_mono': 110.001,
            'ended_mono': 110.015,
            'send_lag_ms': 1.0,
            'outcome': 'accepted',
            'reason_code': '',
            'run_uuid': '11111111-1111-7111-8111-111111111111',
        },
        {
            'stream': 'durable',
            'req_id': 'd2',
            'attempt': 1,
            'scheduled_wall': base_wall + 35.0,
            'scheduled_mono': 135.0,
            'started_mono': 135.002,
            'ended_mono': 145.002,
            'send_lag_ms': 2.0,
            'outcome': 'not_accepted',
            'reason_code': 'DATABASE_UNAVAILABLE',
            'run_uuid': '',
        },
        {
            'stream': 'durable',
            'req_id': 'd2',
            'attempt': 2,
            'scheduled_wall': base_wall + 35.0,
            'scheduled_mono': 135.0,
            'started_mono': 152.0,
            'ended_mono': 152.05,
            'send_lag_ms': 0.0,
            'outcome': 'accepted',
            'reason_code': '',
            'run_uuid': '22222222-2222-7222-8222-222222222222',
        },
        {
            'stream': 'task',
            'req_id': 't1',
            'attempt': 1,
            'scheduled_wall': base_wall + 60.0,
            'scheduled_mono': 160.0,
            'started_mono': 160.001,
            'ended_mono': 160.010,
            'send_lag_ms': 1.0,
            'outcome': 'accepted',
            'reason_code': '',
            'run_uuid': '33333333-3333-7333-8333-333333333333',
        },
    ]
    (tmp_path / 'attempts.jsonl').write_text('\n'.join(json.dumps(r) for r in attempt_rows) + '\n', encoding='utf-8')
    (tmp_path / 'cpu_samples.jsonl').write_text(
        json.dumps({'ts_mono': 150.0, 'process_cpu_pct': 22.0, 'main_thread_cpu_pct': 18.0, 'inflight_requests': 4}) + '\n',
        encoding='utf-8',
    )
    (tmp_path / 'db_outcomes.json').write_text(
        json.dumps(
            {
                'durable': [
                    {
                        'run_uuid': '11111111-1111-7111-8111-111111111111',
                        'completed': True,
                        'state_label': 'COMPLETED',
                        'started_at_epoch': base_wall + 10.015,
                        'ended_at_epoch': base_wall + 10.25,
                    },
                    {
                        'run_uuid': '22222222-2222-7222-8222-222222222222',
                        'completed': True,
                        'state_label': 'COMPLETED',
                        'started_at_epoch': base_wall + 52.05,
                        'ended_at_epoch': base_wall + 53.0,
                    },
                ],
                'task': [
                    {
                        'run_uuid': '33333333-3333-7333-8333-333333333333',
                        'completed': True,
                        'state_label': 'COMPLETED',
                        'started_at_epoch': base_wall + 60.01,
                        'ended_at_epoch': base_wall + 60.05,
                    },
                ],
            },
        ),
        encoding='utf-8',
    )

    report = analyze_run_dir(tmp_path)
    assert isinstance(report.validity, ValidRun)
    assert report.durable.not_acknowledged_count == 0
    assert report.durable.not_executed_count == 0
    assert report.durable.acknowledged_missing_after_failover == 0
    assert report.cluster.worker_restarts_total == 1
    assert report.cluster.workflow_steps_ran_more_than_once == 3
    assert (tmp_path / 'summary.json').is_file()
    assert (tmp_path / 'report.md').is_file()
    assert (tmp_path / 'per_second_durable.csv').is_file()
    assert (tmp_path / 'per_second_task.csv').is_file()

    suite_md = format_suite_markdown([report], title='Test suite')
    assert 'unit-short-cut' in suite_md
    assert 'Steps >1x' in suite_md


def test_percentile_bounds() -> None:
    assert percentile([], 99.0) is None
    assert percentile([1.0, 2.0, 3.0, 4.0, 5.0], 50.0) == 3.0
    assert percentile([1.0, 2.0, 3.0, 4.0, 5.0], 99.0) == 5.0
    assert percentile([float(n) for n in range(1, 201)], 99.0) == 198.0


def test_exact_60s_and_1800s_outcome_boundaries() -> None:
    base_wall = 1_700_000_000.0
    attempts = [
        _attempt('ok-fast', scheduled_mono=0.0, ended_mono=1.0, run_uuid='u1'),
        _attempt('ack-at-60', scheduled_mono=0.0, ended_mono=60.0, run_uuid='u2'),
        _attempt('ack-at-60.1', scheduled_mono=0.0, ended_mono=60.1, run_uuid='u3'),
        _attempt('never-ack-but-ran', scheduled_mono=0.0, ended_mono=10.0, outcome=AttemptOutcomeKind.MAYBE_ACCEPTED, run_uuid='u4'),
        _attempt('late-exec-1800.1', scheduled_mono=0.0, ended_mono=1.0, run_uuid='u5'),
        _attempt('never-exec', scheduled_mono=0.0, ended_mono=10.0, outcome=AttemptOutcomeKind.NOT_ACCEPTED, run_uuid=''),
    ]
    db_outcomes = {
        'u1': DbRunOutcome('u1', True, 'COMPLETED', base_wall + 1.0, base_wall + 2.0),
        'u2': DbRunOutcome('u2', True, 'COMPLETED', base_wall + 60.0, base_wall + 61.0),
        'u3': DbRunOutcome('u3', True, 'COMPLETED', base_wall + 60.1, base_wall + 90.0),
        'u4': DbRunOutcome('u4', True, 'COMPLETED', base_wall + 10.0, base_wall + 100.0),
        'u5': DbRunOutcome('u5', True, 'COMPLETED', base_wall + 1.0, base_wall + 1800.1),
    }
    m = analyze_stream(
        stream=StreamKind.DURABLE,
        attempts=attempts,
        db_outcomes=db_outcomes,
        t_start_mono=0.0,
        t_start_wall=base_wall,
        t_load_end_mono=100.0,
        t_cut_mono=None,
        t_promote_end_mono=None,
    )
    assert m.offered_count == 6
    assert m.not_acknowledged_count == 3
    assert m.not_executed_count == 2
    assert m.completion_p99_s == 100.0

    no_result = analyze_stream(
        stream=StreamKind.DURABLE,
        attempts=[_attempt('open', scheduled_mono=0.0, ended_mono=1.0, run_uuid='u-open')],
        db_outcomes={'u-open': DbRunOutcome('u-open', False, 'ACTIVE', base_wall + 1.0, None)},
        t_start_mono=0.0,
        t_start_wall=base_wall,
        t_load_end_mono=100.0,
        t_cut_mono=None,
        t_promote_end_mono=None,
    )
    assert no_result.not_acknowledged_count == 0
    assert no_result.not_executed_count == 1
    assert no_result.completion_p99_s is None


def test_payload_helper_is_always_128_bytes() -> None:
    from failover_bench.types import make_step_payload

    short = make_step_payload('r1', 0, 0)
    long_id = make_step_payload('x' * 200, 7, 2)
    assert len(short.encode('utf-8')) == STEP_PAYLOAD_BYTES == 128
    assert len(long_id.encode('utf-8')) == STEP_PAYLOAD_BYTES == 128
    assert short.startswith('r1:00:00:')


def test_poisson_offsets_deterministic_and_bounded() -> None:
    from failover_bench.types import build_poisson_offsets

    a = build_poisson_offsets(25.0, 10.0, seed=42)
    b = build_poisson_offsets(25.0, 10.0, seed=42)
    assert a == b
    assert len(a) > 150
    assert all(0.0 < t < 10.0 for t in a)
    assert all(a[i] <= a[i + 1] for i in range(len(a) - 1))
    assert build_poisson_offsets(0.0, 10.0, seed=42) == []
