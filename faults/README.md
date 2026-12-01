# Horsies Fault Harness

Reproducible black-box fault-injection suite for Horsies durability and recovery verification.

## Scope

The Compose stack runs one PostgreSQL instance, Toxiproxy (`worker-pg`, `worker-session-pg`,
`producer-pg`, and `web-pg`), and isolated worker containers (`init: true`) on a private Docker
Compose network with **zero host port bindings** and **no privileged network
operations** (blackholes use Toxiproxy `timeout=0`, not `iptables`).

| Row | Fault | Client(s) | Calibrated |
| --- | --- | --- | --- |
| L1-refuse | Active DB refusal (Toxiproxy `enabled=False`, verified `pg_stat_activity` 0 worker/session backends at start and before restore) at `ISOLATED` finalize (2s control; 5s, 30s past old 3.5s span) | Python | Yes (`default-bounds`) |
| L1-blackhole | Silent network blackhole (Toxiproxy `timeout=0`, verified worker/session backends remain open before restore) at `ISOLATED` finalize (30s = 20s child finalizing marker bound + 10s parent held-end window) | Python | Yes (`default-bounds`) |
| L1-pause | Frozen PostgreSQL server (`docker pause postgres`, verified two closed-result protocol timeout probes) at `ISOLATED` finalize (30s = 20s child finalizing marker bound + 10s parent held-end window; finalize survival only) | Python | Yes (`default-bounds`) |
| L1-modes | Active DB refusal (2s controls; 5s past old 3.5s span) at finalize across `SHARED_ASYNC`, `SHARED_THREAD`, and simultaneous 64-row `SHARED_ASYNC` batch end | Python | Yes (`default-bounds`) |
| L2 | Worker `SIGKILL` during finalize commit (verified live row pre-kill, exit `137`) | Python | No |
| L3 | Downstream `reset_peer` during 20-task claim burst (`unstarted-is-not-a-crash/lost-claim-reply`) | Python | No |
| L3-start | Downstream `reset_peer` (`toxicity=0.5`) hitting `horsies_start_attempt` reply after commit (`unstarted-is-not-a-crash/lost-start-reply`); proven via `horsies_finalize_unstarted_released_total{from="running"} >= 1` and `claim_count >= 2` | Python | No |
| L4 | PostgreSQL container restart mid-flight across 8 diamond workflows | Python | No |
| L5 | `SIGSTOP` worker parent PID only (`init: true` + Exec API; `ISOLATED` retryable & default policy, `SHARED_ASYNC`, and `SHARED_THREAD` children kept running) past stale threshold, then `SIGCONT` | Python | Yes |
| L7 | Network blackhole (Toxiproxy `timeout=0` on worker + session proxies) and frozen PostgreSQL server (`docker pause postgres`) | Python | Yes (`default-bounds`) |
| L9 | Downstream `reset_peer` on producer `send()` (9A keyed+resend, 9B unkeyed+resend, 9C negative control) | Python | No |
| L10 | Poison task (`os._exit(1)`) with `max_retries=20` | Python | No |
| L15-{python,rust,ts}-{cold,refuse,pause} | Observe-only mounted monitoring web UI (`/monitoring`) and standalone `horsies metrics` fleet collector under cold-boot `db.refuse`, warm `db.refuse` (`web-pg` disabled + 0 backends), and warm `db.pause` (`docker pause postgres` + unresponsive `SELECT 1` probe) — proves HTTP 503 within lower/upper bounds, `schema_state != ABSENT` (`UNKNOWN` when cold, retained `MATCH` when warm), zero DDL via PostgreSQL `ddl_command_start` event trigger, per-query fleet error counter growth, and zero-restart recovery | Python, Rust, TypeScript | No |
| L16 | `pg_terminate_backend` on verified `LISTEN` backend + isolated beat-miss fallback (session proxy disabled) | Python | No |
| L17 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |
| L22 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` and `docker pause postgres` shorter than declared tolerance (fast 5s < 8s; default-bounds 45s < 60s) (`worker-fails-closed/below-tolerance`) — proves no fail-closed stop, runner beats cancel once per `I` with cancel-to-reply measured from `pg_locks`/`pg_stat_activity`, zero beats during fault, and resumption within one retry | Python | Yes (`default-bounds`) |
| L23 | Open reader holding `AccessShareLock` on `horsies_key_reservations` while embedded `Online` migration `1014` waits for `AccessExclusiveLock` (`worker-fails-closed/ddl-behind-reader`) — proves `55P03` lock-timeout give-up, queued keyed-send unblock, automatic retry on reader end, `LockWaitExhausted` (`55P03`, `retryable=True`) after 5 runs when reader stays, `T=0` (`OutageTolerance.none()`) 1ms floor (never `lock_timeout=0`), and zero worker fail-closed stops | Python | Yes (`default-bounds`) |
| L36 | Downstream `reset_peer` on worker finalize bursts (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`, 64-row batch) and multi-mode diamond workflow phase-2 replies | Python | No |
| L37-rust-L2 / L37-ts-L2 | Rust and TypeScript worker images: `SIGKILL` during finalize commit (`task-end-survives-outage/kill-in-finalize`) | Rust, TypeScript | No |
| L37-rust-L3-start / L37-ts-L3-start | Rust and TypeScript worker images: downstream `reset_peer` hitting `horsies_start_attempt` reply after commit (`unstarted-is-not-a-crash/clients`); proven via `horsies_finalize_unstarted_released_total{from="running"} >= 1` and `claim_count >= 2` | Rust, TypeScript | No |
| L37-rust-L3-claim / L37-ts-L3-claim | Rust and TypeScript worker images: downstream `reset_peer` on `claim_pass` reply (`unstarted-is-not-a-crash/lost-claim-reply-clients`) | Rust, TypeScript | No |
| L37-rust-L5 / L37-ts-L5 | Rust and TypeScript worker images: parent `SIGSTOP` with live children across all execution modes (`no-overlapping-attempts/clients`) | Rust, TypeScript | No |
| L38 | Worker parent `SIGKILL` after workflow phase-1 commit, before phase-2 (held by upstream latency toxic); peer reaper recovers after grace | Python | No |
| L39 | `db.refuse` on worker proxies longer than `workflow_recovery_failure_limit` reaper check intervals across 8 diamond workflows | Python | No |
| L39B | No task claimed before the liveness lock is regained after a `db.refuse` outage longer than `liveness_regain_bound_s` (verified via public `/livez`, `/readyz`, and `/metrics`) | Python | No |
| L40 | Side client saturates PostgreSQL `max_connections` (`SQLSTATE 53300`) below `W` (no lost end, retryable send errors, no premature fail-closed) and past `W` (fail-closed + zero-overlap recovery after release) | Python | No |
| L44-net-cut | `docker network disconnect` of a direct-connected worker (`worker-direct` -> `postgres:5432`) with PostgreSQL server keepalives off and on; proves held child stops before reconnect and before attempt 2 starts, fail-closed exit, and single fenced commit | Python | No |
| L44-silent-peer | `docker network disconnect` of a direct-connected worker (`worker-direct` -> `postgres:5432`) comparing server keepalives off (advisory lock held, stale-heartbeat recovery window) vs on (server drops session and releases lock within derived bound; earlier recovery on `default-bounds`) | Python | Yes (`default-bounds`) |
| L44-socket | `docker network disconnect` of a direct-connected Python `Horsies` client (`client-direct` -> `postgres:5432`) proving active-write (`DEFAULT_TCP_USER_TIMEOUT_MS`) and idle-socket (`tcp_keepalives` + `DEFAULT_TCP_USER_TIMEOUT_MS`) dead-socket detection | Python | No |
| L45 | Worker container Linux CFS CPU quota (`0.25 vCPU`) with 4 concurrent CPU-bound `ISOLATED` children (no false fail-closed; runner beat lateness recorded) | Python | No |

## Black-Box Rules

- Fault rows drive public APIs (`TaskHandle`, `WorkflowHandle`, `Horsies`, `horsies.monitoring`) and real processes.
- Fault-trigger proof and per-row verdict counting use public APIs and external observables only (`horsies.monitoring`, `TaskHandle` / `WorkflowHandle`, worker `--metrics-listen` `/livez` / `/readyz` / `/metrics`, `pg_stat_activity`, `pg_locks`, Toxiproxy proxy state, container exit codes, `/proc/<pid>/status`, and external marker/fenced tables).
- No verdict reads internal log strings. Container logs (`DockerCtl.diagnostic_logs`) are captured strictly as diagnostic artifacts under `out/logs/` and startup error messages.
- No custom white-box decoders of internal binary/JSON columns: attempt history and task/workflow state are read via `horsies.monitoring`.
- **Single-host clock assumption:** Wall-clock comparisons between worker task markers (`ts_wall`) / PostgreSQL timestamps (`attempt.started_at`, `completed_at`, `failed_at`) and runner timestamps (`L1-refuse`, `L1-blackhole`, `L1-pause`, `L1-modes`, `L7`, `L16`, `L17`, `L38`) assume all containers share one Docker host kernel clock (`CLOCK_REALTIME`).
- **L39 reaper-interval observability bound:** With `pool_size >= 2`, the reaper's advisory gate (`run_under_gate`) skips intervals as `GatedPass::Unavailable` when PostgreSQL refuses connections and does not increment `horsies_recovery_pass_failures_total`. L39 therefore proves elapsed reaper check intervals via wall-clock outage duration, zero worker DB backends, and live worker `/livez`, rather than a per-pass failure counter. In both `fast` (`30s > 25s`) and `default-bounds` (`900s > 95s`), L39's outage also exceeds `liveness_regain_bound_s`, and L39 requires zero fail-closed restarts after restore.

## Permitted Direct Database Reads

Every remaining direct SQL query in `faults/tier1/` is listed below with its reason; any unlisted internal table read is a defect:

| File | Function | Tables / Catalogs | Reason |
| --- | --- | --- | --- |
| `harness/db.py` | `wait_postgres`, `probe_postgres_liveness`, `install_ddl_guard`, `read_ddl_events`, `remove_ddl_guard`, `ensure_external_tables`, `truncate_all` | `horsies_*`, `fault_*`, `pg_event_trigger`, `SELECT 1` | Harness test-isolation setup, cleanup, closed-result paused-server protocol liveness probe (`L1-pause`, `L15-*-pause`), and `ddl_command_start` zero-DDL event trigger proof (`L15-*-{cold,refuse,pause}`) |
| `harness/db.py` | `fetch_external_write_summary` | `fault_fenced_*`, `fault_unfenced_writes` | External harness side-effect tables (user-domain store under test) |
| `harness/db.py` | `list_app_backend_pids`, `wait_for_app_connection`, `find_worker_listen_backends`, `wait_listen_backends_gone`, `terminate_backends`, `terminate_app_backends`, `terminate_app_backends_and_wait`, `list_advisory_lock_backend_pids`, `fetch_pg_clock_epoch`, `has_waiting_lock_on_table`, `list_table_lock_waiters`, `list_online_ddl_lock_waiters`, `open_online_ddl_access_share_lock`, `has_granted_table_lock`, `ensure_hog_backends_cleared`, `ConnectionExhaustionHog` | `pg_stat_activity`, `pg_locks`, `pg_settings`, `clock_timestamp()`, `SHOW max_connections`, `SHOW superuser_reserved_connections`, `LOCK TABLE ... IN ACCESS SHARE MODE` | PostgreSQL system catalogs, lock acquisition (zero row reads), and server clock used as external observables for backend readiness, dropped-connection/backend proof (`L36`, `L39`, `L39B`, `L44-socket`), `LISTEN` disconnect proof (`L16`), lock contention and beat cancel-to-reply / DDL wait-episode proofs (`L17`, `L22`, `L23`), server-counted `max_connections` saturation and hog cleanup (`L40`), and server-keepalive advisory lock release and same-clock timestamps (`L44-net-cut`, `L44-silent-peer`) |
| `harness/db.py` | `fetch_migration_max_version`, `rewind_migrations_from`, `fetch_live_worker_outage_tolerances_ms` | `horsies_migrations`, `horsies_worker_liveness`, `pg_locks` | Harness setup/cleanup and live-worker tolerance readback for `L23` (`ddl-behind-reader`): rewinds bookkeeping rows from `1014` so the embedded `Online` migration runs through the real schema installer, verifies full chain restoration in cleanup, and confirms live worker recorded `outage_tolerance_ms` (including `0` for `OutageTolerance.none()`) |
| `harness/db.py` | `read_server_tcp_keepalives`, `configure_server_tcp_keepalives`, `reset_server_tcp_keepalives` | PostgreSQL server GUCs (`ALTER SYSTEM` / `SHOW tcp_*`) | Server-side TCP keepalive fault configuration and verification in `L44-net-cut` and `L44-silent-peer` (`server_keepalive_off` vs `server_keepalive_on`); `ALTER SYSTEM` modifies `postgresql.auto.conf` of the shared Compose PostgreSQL server and is reset and verified back to defaults in `finally` and between every row |
| `harness/db.py` | `fetch_runner_heartbeat_timestamps` | `horsies_heartbeats` | Per-task `role = 'runner'` heartbeat `sent_at` timestamps (PostgreSQL `NOW()` clock, 1-hour leaf retention floor) used in `L22`, `L23`, and `L45` to prove zero beats during below-tolerance faults, prompt beat resumption, continuous beating under DDL contention, and beat gap/lateness under container CPU starvation (no public monitoring API exposes raw heartbeat series) |
| `harness/db.py` | `fetch_live_finalizing_at_set` | `horsies_tasks.finalizing_at` | Diagnostic metric in `L2` (public `TaskDetail` already drives the pre-commit `RUNNING` trigger check) |
| `harness/db.py` | `fetch_phase2_pending_count` | `horsies_workflow_phase2_pending` | Trigger observation in `L4` and diagnostic metric only in `L36` and `L38` (`L36` and `L38` verdicts use public `horsies.monitoring` node/task states and timestamps; no public API exposes the internal pending queue) |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-1) | `horsies_tasks`, `horsies_task_history` | Persisted task outcome uniqueness check (the database's own terminal record is the outcome users rely on) |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-3) | `fault_fenced_committed`, `fault_fenced_state` | External fenced-store double-write check |
| `harness/invariants.py` | `check_all_invariants` (INV-4) | `horsies_workflows`, `horsies_workflow_tasks`, `horsies_workflow_phase2_pending`, `horsies_workflow_recovery_failures` | Persisted workflow terminalization and pending/failure cleanup check |

Note: INV-2 (attempt bounds/density), INV-6 (keyed send replay and `ScheduleStateInfo`), `L3` reclaim counts, `L4` workflow task lists, and `L9` subcase task counts all run strictly through public `Horsies` and `horsies.monitoring` APIs.

## Timing Profiles

Select with `FAULT_PROFILE`:

- `fast` (default on branch pushes): `runner_heartbeat_interval_ms=1000`,
  `running_stale_threshold_ms=50000` -> `fail_closed_window=25.0s`,
  `finalizing_stale_threshold_ms=30000`, `claimed_stale_threshold_ms=4000`,
  `check_interval_ms=1000`, `crashed_worker_recovery_grace_ms=1000`,
  `claim_lease_ms=4000`, `max_claim_renew_age_ms=6000`, URLs with
  `connect_timeout=1`, `drain_timeout=10s`, and
  `database_outage_tolerance=tolerate(8 s, 32 MiB)`. The regain bound of a
  worker is then 25 s and its owner-gone span 40 s.
- `default-bounds`: production `v0.8.2` defaults (`RecoveryConfig()`:
  `runner_heartbeat_interval_ms=30000`, `running_stale_threshold_ms=300000` ->
  `fail_closed_window=150.0s`, `finalizing_stale_threshold_ms=300000`,
  `claimed_stale_threshold_ms=120000`, `check_interval_ms=30000`,
  `crashed_worker_recovery_grace_ms=10000`, default `claim_lease_ms`,
  `max_claim_renew_age_ms=180000`), `connect_timeout` 10 s, `drain_timeout=300s`,
  and `database_outage_tolerance=tolerate(60 s, 256 MiB)`. The regain bound is
  95 s and the owner-gone span 110 s.
  - **Calibrated `default-bounds` `L1-refuse`, `L1-blackhole`, `L1-pause`, `L1-modes` (`GREEN`):**
    all 11 sub-cases survive finalize outages within `tolerate(60s, 256 MiB)` with
    public `attempt.started_at` / `completed_at` window proof, worker `/metrics`
    `horsies_finalize_held_ends >= 1` (`64` on `batch64`), per-task stored result
    equality, `1` attempt per task, `0` worker restarts, and verified clean teardown
    (`refuse`: 2s control `1.19s`, 5s `1.40s`, 30s `1.43s` DB flush after restore;
    `blackhole 30s`: `held_ends=1` at `20.17s` for `9.93s`, flush `0.61s`;
    `pause 30s`: `held_ends=1` at `20.18s` for `10.40s`, flush `0.05s`, finalize
    survival only — general statement-deadline checks are separate;
    `SHARED_ASYNC` / `SHARED_THREAD` 2s controls & 5s and `64/64` batch ends
    flush in `1.15s`–`1.44s`).
  - **Calibrated `default-bounds` `L44-silent-peer` (`GREEN`):**
    `server_keepalive_off` holds the advisory lock past recovery and recovers
    at `300.01s` (within `[270s, 330s]`); `server_keepalive_on` releases the
    lock at `8.68s` (`<= 21.0s`) and recovers at `119.93s` (within
    `[75s, 156s]`, `180.08s` faster than OFF), with `exit=79` and zero
    overlapping attempts.
  - **Calibrated `default-bounds` `L22` (`GREEN`):**
    `lock_below_tolerance` (`45.034s < 60s`) cancels `2` blocked runner beats at
    `[30.002s, 30.05s]` with cancel-to-reply `[0.002s, 0.05s]`, `0` beats during
    the lock, resumes beating `0.01s` after unlock (`<= 8.0s`), and completes in
    `1` attempt with `0` restarts; `pause_below_tolerance` (`45.607s < 60s`)
    records two `NO_ANSWER_WITHIN_TIMEOUT` protocol probes, `0` beats during the
    pause, resumes beating `0.027s` after unpause (`<= 18.0s`), and completes in
    `1` attempt with `0` restarts.
  - **Calibrated `default-bounds` `L23` (`GREEN`):**
    `exhausted_live_worker_t` (`expected_lock_wait=30.0s = min(60s, 30s)`)
    observes all `5` `AccessExclusiveLock` wait episodes in `152.618s` (within
    `[148s, 162s]`), returns retryable `SCHEMA_INIT_FAILED` (`sqlstate=55P03`)
    with `horsies_migrations` unchanged at `1013`, unblocks a queued keyed send
    in `28.028s`, and keeps the worker alive (`6` beats, `max_gap=30.003s`);
    `retry_succeeds_after_reader_ends` completes run-1's `55P03` wait and
    installs the full migration chain cleanly (`1019/1019`);
    `tolerance_zero_1ms_floor` (`OutageTolerance.none()` recorded as `0ms`)
    exhausts all `5` runs with `55P03` in `1.657s` (`<= 10.0s`, proving the
    `1ms` floor rather than `lock_timeout=0`) and exits cleanly (`0`).
  - **Known interim on `default-bounds` L7:** until the reaper reads each
    owner's recorded bound from its liveness row (a later product PR), the
    reaper still uses compiled `OWNER_GONE_SPAN = 75 s`, which is shorter than
    the worker's derived `regain_bound = 95 s` (a 20 s reaper-before-worker
    overlap window). A `RED` on `default-bounds` L7 reflects that known product
    interim rather than a harness defect.

Both profiles use the same worker profiles: `fault-worker` runs 4 isolated
children, 1 shared async child of 64 seats and 1 shared thread child of 4 seats;
`fault-reaper` runs 2 isolated children, 1 shared async child of 4 seats and
1 shared thread child of 4 seats.

## Verdict Rubric

Defined authoritatively by the closed `Verdict` enum in `faults/tier1/harness/report.py` and applied consistently across all rows:

- **`GREEN`**: Fault trigger was empirically proven (`fault_proof` non-empty), shared invariants passed (`0` violations), and the row's durability property held under its documented precondition (including when a negative control deliberately violates the precondition to verify why the safe API is required, as in L9 9C).
- **`AMBER`**: Fault trigger was empirically proven (`fault_proof` non-empty) and shared invariants held (`0` violations), and the row's invariant holds only with a limit explicitly stated in the public docs at the cited `doc_limit_ref` (`path#heading-anchor`). An undocumented limit or open defect is **`RED`**, never `AMBER`.
- **`RED`**: Fault trigger was proven (`fault_proof` non-empty) and a durability invariant, shared invariant, or uncaught post-injection recovery/completion check failed, or an undocumented limit was observed.
- **`INCONCLUSIVE`**: The fault was injected, but external observables could not prove that it hit the required window or timing (e.g., L7 in `fast`, where `fail_closed_window - runner_heartbeat` is `24s <= 25s` derived `regain_bound`, so liveness exit-79 cannot be deterministically isolated from the runner-heartbeat watchdog). Never reported as `GREEN`.
- **`SETUP_FAILED`**: Harness setup failed *before* fault injection started (pytest setup phase, injection-tool error, or invariant-check DB failure). Post-injection product exceptions record `RED`.
- **`NOT_EXERCISED`**: No run reached the fault (row not built, skipped due to an unmet host requirement, or a row precondition/retry budget did not reach fault injection).

## Shared Invariants

Every test runs the shared invariant checker (`faults/tier1/harness/invariants.py`)
after the workload settles:

1. Each sent task has zero rows in `horsies_tasks` and exactly one terminal row
   in `horsies_task_history` (no duplicates anywhere in history).
2. Recorded attempts per task (read through `horsies.monitoring.get_task_detail`
   with bounded transient DB retries) satisfy `len(attempts) <= max_retries + 1`
   with dense attempt numbering `1..=N`.
3. No two attempts of the same task both commit to the fenced external table
   (`fault_fenced_committed`).
4. No workflow node in `horsies_workflow_tasks` stays non-terminal after its
   workflow is terminal; no `RUNNING` workflow remains after all its nodes are
   terminal (after one reaper cycle); no unresolved rows stay in
   `horsies_workflow_phase2_pending` or `horsies_workflow_recovery_failures`.
5. Every worker/reaper exit code matches its expected lifecycle set:
   `CLEAN_STOP` (`{0}`), `FAIL_CLOSED` (`{1, 77, 79}`),
   `CLEAN_OR_FAIL_CLOSED` (`{0, 1, 77, 79}`), or `INJECTED_SIGKILL` (`{137}`).
6. Every keyed send has at most one task (verified via observed handle IDs and
   public same-key replay) and every recurring schedule (`ScheduleStateInfo` via
   `horsies.monitoring.list_schedules`) points to an existing task.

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

## Unified Dispatcher (`faults/run`)

`faults/run` resolves and executes durability proofs defined in `faults/manifest.toml` across Rust core, Python, Rust, TypeScript, and Tier 1 fault rows:

```bash
faults/run --resolve-only
faults/run --guarantee <id> --i-understand-this-drops-databases
faults/run --client <python|rust|typescript> --i-understand-this-drops-databases
faults/run --all --i-understand-this-drops-databases
```

### Safety Rules

- Executing proofs requires explicit opt-in (`--i-understand-this-drops-databases` or `HORSIES_FAULTS_OPT_IN=1`).
- The disposable PostgreSQL server URL is read strictly from `HORSIES_TEST_DATABASE_URL`, and the transaction-mode pooler URL strictly from `HORSIES_TEST_DATABASE_URL_TRANSACTION`. Legacy or fallback variables (`DATABASE_URL`, `DB_PASSWORD`, `HORSES_E2E_DB_URL`, `.env`, `localhost`) are never used and are stripped from every child environment.
- `HORSIES_PGBOUNCER_TEST=1` and `HORSIES_TEST_DATABASE_URL_TRANSACTION` are passed ONLY to entries that declare `requires = ["pgbouncer"]` and are always stripped for all other entries so non-PgBouncer suites run in fresh per-session `horsies_test_*` databases.
- Before executing any proof that requires PostgreSQL, `faults/run` connects to `HORSIES_TEST_DATABASE_URL` and refuses (exit `2`, `NonDisposableServerError`) if the server holds any database other than `postgres`, `template0`, `template1`, and `<prefix>*` (default `horsies_test_`, configurable only via `HORSIES_TEST_DATABASE_PREFIX`).

### Exit-Code Policy

- **`0`**: Default mode when every selected entry finishes `GREEN`, `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`; `--baseline` when no entry is `SETUP_FAILED`; `--resolve-only` when all runnable entries resolve.
- **`1`**: Default mode when any entry is `RED` or `SETUP_FAILED`; `--assert-all-green` when any entry is not `GREEN` (including `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`); `--baseline` when any entry is `SETUP_FAILED`; `--resolve-only` when any entry fails resolution.
- **`2`**: Usage error, invalid manifest (including `kind="LINK"` paired with `runner="missing"`), unknown guarantee, missing opt-in, missing required database/pooler URL, invalid `HORSIES_TEST_DATABASE_PREFIX`, or server disposability refusal.
