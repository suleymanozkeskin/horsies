# Horsies Fault Harness

Reproducible fault-injection suite for Horsies durability and recovery verification.

## Tier 1 Scope

Tier 1 exercises one PostgreSQL instance, Toxiproxy (`worker-pg`, `worker-session-pg`,
and `producer-pg`), and isolated worker containers (`init: true`) on a private Docker
Compose network with **zero host port bindings** and **no privileged network
operations** (blackholes use Toxiproxy `timeout=0`, not `iptables`).

| Row | Fault | Client(s) | Calibrated |
| --- | --- | --- | --- |
| L1 | DB outage during task finalize (2s, 5s, 30s active refuse + 5s blackhole) | Python | Yes (`default-bounds`) |
| L2 | Worker `SIGKILL` during finalize commit (verified live row pre-kill, exit `137`) | Python | No |
| L3 | Downstream `reset_peer` during 20-task claim burst | Python | No |
| L4 | PostgreSQL container restart mid-flight across 8 diamond workflows | Python | No |
| L5 | `SIGSTOP` worker parent PID only (`init: true` + Exec API; isolated child kept running) past stale threshold, then `SIGCONT` | Python | Yes |
| L7 | Network blackhole (Toxiproxy `timeout=0` on worker + session proxies) | Python | Yes (`default-bounds`) |
| L9 | Downstream `reset_peer` on producer `send()` (9A keyed+resend, 9B unkeyed+resend, 9C negative control) | Python | No |
| L10 | Poison task (`os._exit(1)`) with `max_retries=20` | Python | No |
| L16 | `pg_terminate_backend` on verified `LISTEN` backend + isolated `BeatMisses` fallback (session proxy disabled) | Python | No |
| L17 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |

## Timing Profiles

Select with `FAULT_PROFILE`:

- `fast` (default on branch pushes): short `RecoveryConfig` thresholds
  (`runner_heartbeat_interval_ms=1000`, `running_stale_threshold_ms=8000` ->
  `fail_closed_window=4.0s`, `finalizing_stale_threshold_ms=8000`,
  `claimed_stale_threshold_ms=4000`, `check_interval_ms=1000`,
  `crashed_worker_recovery_grace_ms=1000`, `claim_lease_ms=4000`,
  `max_claim_renew_age_ms=6000`).
  - **Known constant gap:** `LIVENESS_REGAIN_BOUND` (`60s`) and
    `OWNER_GONE_SPAN` (`75s`) in `core/src/worker/liveness.rs:62,71` are compiled
    constants with no runtime override. Product code is untouched in baseline
    runs, so `L7` marks `INCONCLUSIVE` in `fast` (`4.0s < 60.0s`) and `L1`
    notes that `fast`'s `4.0s` fail-closed window confounds `blackhole_5s`.
- `default-bounds`: production `v0.8.2` defaults (`RecoveryConfig()`:
  `runner_heartbeat_interval_ms=30000`, `running_stale_threshold_ms=300000` ->
  `fail_closed_window=150.0s`, `finalizing_stale_threshold_ms=300000`,
  `claimed_stale_threshold_ms=120000`, `check_interval_ms=30000`,
  `crashed_worker_recovery_grace_ms=10000`, default `claim_lease_ms`,
  `max_claim_renew_age_ms=180000`, `LIVENESS_REGAIN_BOUND=60s`,
  `OWNER_GONE_SPAN=75s`). Harness worker profiles use `drain_timeout=15s`.

## Verdict Rubric

Defined authoritatively in `faults/tier1/harness/report.py` and applied consistently across all rows:

- **`GREEN`**: Fault trigger was empirically verified, shared SQL invariants passed (`0` violations), and the row's durability property held under its documented precondition (including when a negative control deliberately violates the precondition to verify why the safe API is required, as in L9 9C).
- **`AMBER`**: Fault trigger was empirically verified and Horsies internal SQL invariants held (`0` violations), **but** the safe Horsies API still exhibits an inherent at-least-once limit or an open phase gap (e.g., L2 lost finalize / unfenced duplicate on `SIGKILL`; L5 zombie child executing unfenced writes after claim loss while parent is `SIGSTOP`'d; L4 worker/reaper requiring supervisor restart after a brief DB restart).
- **`RED`**: A durability invariant, shared SQL invariant, or uncaught post-injection recovery/completion check failed.
- **`INCONCLUSIVE`**: The target fault trigger or profile timing window could not be proved (e.g., L7 in `fast` due to compiled `LIVENESS_REGAIN_BOUND=60s`, or L2/L3/L4/L9/L16 if the fault window was missed). Never reported as `GREEN`.
- **`SETUP_FAILED`**: Harness setup failed *before* fault injection started (pytest setup phase or pre-injection body failure). Post-injection exceptions always record `RED`.

## Shared Invariants

Every test runs the shared SQL invariant checker (`faults/tier1/harness/invariants.py`)
against PostgreSQL after the workload settles:

1. Each sent task has zero rows in `horsies_tasks` and exactly one terminal row
   in `horsies_task_history` (no duplicates anywhere in history).
2. Recorded attempts per task satisfy `len(attempts) <= max_retries + 1` with
   dense attempt numbering `1..=N`.
3. No two attempts of the same task both commit to the fenced external table
   (`fault_fenced_committed`).
4. No workflow node in `horsies_workflow_tasks` stays non-terminal after its
   workflow is terminal; no `RUNNING` workflow remains after all its nodes are
   terminal (after one reaper cycle); no unresolved rows stay in
   `horsies_workflow_phase2_pending` or `horsies_workflow_recovery_failures`.

## Running in CI

The suite runs on GitHub Actions `ubuntu-latest` via `.github/workflows/fault-suite.yml`
(`push` to `fault/**` and `workflow_dispatch`). It is intentionally separate from
`.github/workflows/tests.yml`.

- **Baseline mode (`assert_all_green=false`, default):** `RED`, `AMBER`, and
  `INCONCLUSIVE` verdicts are recorded in the report without failing the CI job;
  only shared SQL invariant violations or uncaught harness/post-fault exceptions
  fail the job. Set `assert_all_green=true` to fail the job on any non-`GREEN`
  verdict.
- **Concurrency:** Grouped by `ref + event_name + profile`, so manual
  `workflow_dispatch` runs do not cancel in-progress `push` runs (or runs of
  another timing profile) on the same branch.

Artifacts written to `faults/tier1/out/`:
- `report.json` — structured per-row observations, timings, and verdicts
- `report.md` — Markdown baseline matrix table
- `logs/` — per-row `worker` and `reaper` container logs
