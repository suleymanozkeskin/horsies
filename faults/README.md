# Horsies Fault Harness

Reproducible fault-injection suite for Horsies durability and recovery verification.

## Tier 1 Scope

Tier 1 exercises one PostgreSQL instance, Toxiproxy, and isolated worker containers
on a private Docker Compose network with **zero host port bindings** and **no
privileged network operations** (blackholes use Toxiproxy `timeout=0`, not `iptables`).

| Row | Fault | Client(s) | Calibrated |
| --- | --- | --- | --- |
| L1 | DB outage during task finalize (2s, 5s, 30s) | Python | Yes |
| L2 | Worker `SIGKILL` during finalize commit | Python | No |
| L3 | `reset_peer` during claim reply | Python | No |
| L4 | DB restart between workflow phase 1 and phase 2 | Python | No |
| L5 | Worker pause (`docker pause` / `SIGSTOP` equivalent) past stale threshold, then resume | Python | Yes |
| L7 | Network blackhole (`Toxiproxy timeout=0`) between worker and DB | Python | Yes |
| L9 | `reset_peer` on producer `send()` (keyed, exact-id `resend()`, fresh unkeyed) | Python | No |
| L10 | Poison task (`os._exit(1)`) with `max_retries=20` | Python | No |
| L16 | `pg_terminate_backend` on worker `LISTEN` connection, then cancel running task | Python | No |
| L17 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |

## Timing Profiles

Select with `FAULT_PROFILE`:

- `fast` (default on branch pushes): short `RecoveryConfig` thresholds
  (`runner_heartbeat_interval_ms=1000`, `running_stale_threshold_ms=8000`,
  `finalizing_stale_threshold_ms=8000`, `claimed_stale_threshold_ms=4000`,
  `check_interval_ms=1000`, `crashed_worker_recovery_grace_ms=1000`,
  `claim_lease_ms=4000`, `max_claim_renew_age_ms=6000`).
  - **Known constant gap:** `LIVENESS_REGAIN_BOUND` (`60s`) and
    `OWNER_GONE_SPAN` (`75s`) in `core/src/worker/liveness.rs` are compiled
    constants with no runtime override. The `fast` profile does not alter
    product code, so liveness-lock expiration paths retain their real 60s/75s
    bounds even under `fast`.
- `default-bounds`: production defaults (`RecoveryConfig()`, default
  `claim_lease_ms`, default `WorkerResilienceConfig()`).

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

Artifacts written to `faults/tier1/out/`:
- `report.json` — structured per-row observations, timings, and verdicts
- `report.md` — Markdown baseline matrix table
- `logs/` — per-row `worker` and `reaper` container logs
