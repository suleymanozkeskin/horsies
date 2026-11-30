# Horsies Fault Harness

Reproducible black-box fault-injection suite for Horsies durability and recovery verification.

## Scope

The Compose stack runs one PostgreSQL instance, Toxiproxy (`worker-pg`, `worker-session-pg`,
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
| L16 | `pg_terminate_backend` on verified `LISTEN` backend + isolated beat-miss fallback (session proxy disabled) | Python | No |
| L17 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |

## Black-Box Rules

- Fault rows drive public APIs (`TaskHandle`, `WorkflowHandle`, `Horsies`, `horsies.monitoring`) and real processes.
- Verdicts assert outcome invariants and external observables only: PostgreSQL state, public monitoring and handle reads, `pg_stat_activity`, Toxiproxy proxy state, container exit codes, `/proc` process states, and external marker/fenced tables.
- No verdict reads internal log strings. Container logs are captured strictly as diagnostic artifacts under `out/logs/`.
- No custom white-box decoders of internal binary/JSON columns: attempt history and task/workflow state are read via `horsies.monitoring`.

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
    constants with no runtime override. Product code is untouched in these
    runs, so `L7` marks `INCONCLUSIVE` in `fast` (`4.0s < 60.0s`) and `L1`
    notes that `fast`'s `4.0s` fail-closed window confounds `blackhole_5s`.
- `default-bounds`: production defaults (`RecoveryConfig()`:
  `runner_heartbeat_interval_ms=30000`, `running_stale_threshold_ms=300000` ->
  `fail_closed_window=150.0s`, `finalizing_stale_threshold_ms=300000`,
  `claimed_stale_threshold_ms=120000`, `check_interval_ms=30000`,
  `crashed_worker_recovery_grace_ms=10000`, default `claim_lease_ms`,
  `max_claim_renew_age_ms=180000`, `LIVENESS_REGAIN_BOUND=60s`,
  `OWNER_GONE_SPAN=75s`). Harness worker profiles use `drain_timeout=15s`.

## Verdict Rubric

Defined authoritatively by the closed `Verdict` enum in `faults/tier1/harness/report.py` and applied consistently across all rows:

- **`GREEN`**: Fault trigger was empirically proven by external observables, shared invariants passed (`0` violations), and the row's durability property held under its documented precondition (including when a negative control deliberately violates the precondition to verify why the safe API is required, as in L9 9C).
- **`AMBER`**: Fault trigger was empirically proven and shared invariants held (`0` violations), and the row's invariant holds only with a limit explicitly stated in the public docs at the cited `doc_limit_ref` line. An undocumented limit or open defect is **`RED`**, never `AMBER`.
- **`RED`**: A durability invariant, shared invariant, or uncaught post-injection recovery/completion check failed, or an undocumented limit was observed.
- **`INCONCLUSIVE`**: The fault was injected, but external observables could not prove that it hit the required window or timing (e.g., L7 in `fast` due to compiled `LIVENESS_REGAIN_BOUND=60s`). Never reported as `GREEN`.
- **`SETUP_FAILED`**: Harness setup failed *before* fault injection started (pytest setup phase or pre-injection body failure). Post-injection exceptions always record `RED`.
- **`NOT_EXERCISED`**: No run reached the fault (row not built, skipped due to an unmet host requirement, or a row with a retry budget did not hit the trigger).

## Shared Invariants

Every test runs the shared invariant checker (`faults/tier1/harness/invariants.py`)
after the workload settles:

1. Each sent task has zero rows in `horsies_tasks` and exactly one terminal row
   in `horsies_task_history` (no duplicates anywhere in history).
2. Recorded attempts per task (read through `horsies.monitoring.get_task_detail`)
   satisfy `len(attempts) <= max_retries + 1` with dense attempt numbering `1..=N`.
3. No two attempts of the same task both commit to the fenced external table
   (`fault_fenced_committed`).
4. No workflow node in `horsies_workflow_tasks` stays non-terminal after its
   workflow is terminal; no `RUNNING` workflow remains after all its nodes are
   terminal (after one reaper cycle); no unresolved rows stay in
   `horsies_workflow_phase2_pending` or `horsies_workflow_recovery_failures`.
5. Every spontaneous worker exit code is in the documented exit set
   (`0, 1, 2, 77, 79, 82`); an intentional `SIGKILL` injection must report `137`.
6. Every keyed send has at most one task in the key window, and every schedule
   slot has at most one task.

## Running in CI

The suite runs on GitHub Actions `ubuntu-latest` via `.github/workflows/fault-suite.yml`
(`push` to `fault/**` and `workflow_dispatch`). It is intentionally separate from
`.github/workflows/tests.yml`.

- **Baseline mode (`assert_all_green=false`, default):** `RED`, `AMBER`, `INCONCLUSIVE`,
  and `NOT_EXERCISED` verdicts are recorded in the report without failing the CI job;
  only shared invariant violations or uncaught harness/post-fault exceptions fail the job.
  Set `assert_all_green=true` to fail the job on any non-`GREEN` verdict.
- **Concurrency:** Grouped by `ref + event_name + profile`, so manual
  `workflow_dispatch` runs do not cancel in-progress `push` runs (or runs of
  another timing profile) on the same branch.

Artifacts written to `faults/tier1/out/`:
- `report.json` — structured per-row observations, timings, and verdicts
- `report.md` — Markdown run matrix table
- `logs/` — per-row `worker` and `reaper` container diagnostic logs
