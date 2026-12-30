# Perennial Fault Harness

Reproducible black-box fault-injection suite for Perennial durability and recovery verification.

## Scope

The Tier 1 Compose stack (`faults/tier1/compose.yaml`) runs one PostgreSQL instance, Toxiproxy
(`worker-pg`, `worker-session-pg`, `producer-pg`, and `web-pg`), and isolated worker containers
(`init: true`) on a private Docker Compose network with **zero host port bindings** and **no
privileged network operations** (blackholes use Toxiproxy `timeout=0`, not `iptables`).

The Tier 2 multi-node Compose stack (`faults/tier2/compose.yaml`) runs a synchronous PostgreSQL
primary (`pg-primary`, `fsync=on`, `synchronous_commit=on`, `synchronous_standby_names='FIRST 1 (pg_standby)'`)
and streaming standby (`pg-standby`, `synchronous_standby_names=''`) behind Toxiproxy (`worker-pg`,
`producer-pg`, `worker-session-pg`, `pg-repl`, `reaper-pg`, `reaper-session-pg`) plus an optional
PgBouncer service (`profiles: ["pooler"]`), also with **zero host port bindings** and `restart: "no"`
on all database and worker services.

| Row | Fault | Client(s) | Calibrated |
| --- | --- | --- | --- |
| L1-refuse | Active DB refusal (Toxiproxy `enabled=False`, verified `pg_stat_activity` 0 worker/session backends at start and before restore) at `ISOLATED` finalize (2s control; 5s and a long refusal past old 3.5s span: 30s on `default-bounds`, 6s on `fast`, the declared tolerance less the 1s verdict margin and 1s headroom) | Python | Yes (`default-bounds`) |
| L1-blackhole | Silent network blackhole (Toxiproxy `timeout=0`, verified worker/session backends remain open before restore) at `ISOLATED` finalize (30s = 20s child finalizing marker bound + 10s parent held-end window) | Python | Yes (`default-bounds`) |
| L1-pause | Frozen PostgreSQL server (`docker pause postgres`, verified two closed-result protocol timeout probes) at `ISOLATED` finalize (30s = 20s child finalizing marker bound + 10s parent held-end window; finalize survival only) | Python | Yes (`default-bounds`) |
| L1-modes | Active DB refusal (2s controls; 5s past old 3.5s span) at finalize across `SHARED_ASYNC`, `SHARED_THREAD`, and simultaneous 64-row `SHARED_ASYNC` batch end | Python | Yes (`default-bounds`) |
| L1-lock | `LOCK TABLE perennial.perennial_attempt_queue, perennial.perennial_task_run_ends IN ACCESS EXCLUSIVE MODE` for `5s` while bodies end on `ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD` and in a 64-row `SHARED_ASYNC` batch — proves the worker holds the ends (`perennial_end_path_held_ends >= 1`) without giving up their span (`perennial_end_path_span_ended_total` unchanged), stays up with `0` restarts, and stores every result once after the lock, with `1` attempt each | Python | Yes (`default-bounds`) |
| L2 | Worker `SIGKILL` during finalize commit (verified live row pre-kill, exit `137`) | Python | No |
| L3 | Downstream `reset_peer` during 20-task claim burst (`R8/lost-claim-reply`) | Python | No |
| L3-start | Downstream `reset_peer` (`toxicity=0.5`) hitting `perennial_start_attempt` reply after commit (`R8/lost-start-reply`); proven via `perennial_finalize_unstarted_released_total{from="running"} >= 1` and `claim_count >= 2` | Python | No |
| L4 | PostgreSQL container restart mid-flight across 8 diamond workflows | Python | No |
| L5-after-beats-{isolated-retryable,isolated-default,shared-async,shared-thread} | `SIGSTOP` worker parent PID only (`init: true` + Exec API) after `>= 3` runner beat passes in `perennial_heartbeats` (`ISOLATED` retryable & default policy, `SHARED_ASYNC`, `SHARED_THREAD`): emits 4 independent mode-suffixed rows proving every child self-terminates with exact exit code `83` (`RUN_LEASE_ENDED_EXIT_CODE`) inside derived `[lower, upper]` lease bounds strictly before attempt 2 starts on PostgreSQL's clock, zero overlap, exact post-`SIGCONT` exit `5`, and immutable attempt-1 history | Python | Yes (`default-bounds`) |
| L5-before-first-beat-{isolated-retryable,isolated-default,shared-async,shared-thread} | `SIGSTOP` worker parent PID only before the first runner beat pass (`0` runner heartbeats in `perennial_heartbeats`; 1 s after run frames on `default-bounds`, immediate on `fast`) across `ISOLATED` (retryable & default policy), `SHARED_ASYNC`, and `SHARED_THREAD`: emits 4 independent mode-suffixed rows proving run-frame initial run leases terminate every child with exit code `83` inside derived `[lower, upper]` bounds strictly before attempt 2 starts with zero overlap | Python | Yes (`default-bounds`) |
| L6-isolated | Linux cgroup v2 OOM kill (`worker-oom`: `mem_limit=1024m`, `swap=0`, `memory.oom.group=0`, sole-worker gate, `35s` watchdog, total row bound) of a rogue `ISOLATED` child beside 3 healthy siblings (`R14/oom` and `X1/oom`) | Python | Yes (`default-bounds`) |
| L6-shared-async | Linux cgroup v2 OOM kill (`worker-oom`: `mem_limit=1024m`, `swap=0`, `memory.oom.group=0`, sole-worker gate, `35s` watchdog, total row bound) of a rogue `SHARED_ASYNC` child sharing 4 seats (`R14/oom` and `X1/oom`) | Python | Yes (`default-bounds`) |
| L7 | Network blackhole (Toxiproxy `timeout=0` on worker + session proxies) and frozen PostgreSQL server (`docker pause postgres`) | Python | Yes (`default-bounds`) |
| L9 | Downstream `reset_peer` on producer `send()` (9A keyed+resend, 9B unkeyed+resend, 9C negative control) | Python | No |
| L10 | Poison task (`os._exit(1)`) with `max_retries=20` | Python | No |
| L15-{python,rust,ts}-{cold,refuse,pause} | Observe-only mounted monitoring web UI (`/monitoring`) and standalone `perennial metrics` fleet collector under cold-boot `db.refuse`, warm `db.refuse` (`web-pg` disabled + 0 backends), and warm `db.pause` (`docker pause postgres` + unresponsive `SELECT 1` probe) — proves HTTP 503 within lower/upper bounds, `schema_state != ABSENT` (`UNKNOWN` when cold, retained `MATCH` when warm), zero DDL via PostgreSQL `ddl_command_start` event trigger, per-query fleet error counter growth, and zero-restart recovery | Python, Rust, TypeScript | No |
| L16 | `pg_terminate_backend` on verified `LISTEN` backend with bounded cancel delivery + 16B no-cancel control with `worker-session-pg` disabled (listener dropped, main-path beats land, running task not cancelled) + 16B session-cut cancel recovery: cancel issued with listener down and 0 session backends, no delivery before restore, then `worker-session-pg` restored and stop-poll cancel delivery within one beat interval | Python | No |
| L17 | `LOCK TABLE perennial_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |
| L20 | `SIGTERM` 1s into a short `db.refuse` outage (fast 3s / default-bounds 15s) with 4 `ISOLATED` held ends (`L12/sigterm-in-outage`) — proves worker enters stopping state without early exit, keeps held ends through outage, commits every result once with exact match, and exits `0` within derived `worker_stop_bound` | Python | Yes (`default-bounds`) |
| L21 | `db.refuse` longer than `self_stop_after` with only `ISOLATED` held ends (`L5/past-regain-bound`) — strictly requires exit `5` within the self-stop bounds and recovery as `FAILED/ATTEMPT_LOST_WITH_WORKER` (`1` attempt, recorded by recovery) strictly after that exit, never before | Python | Yes (`default-bounds`) |
| L22 | `LOCK TABLE perennial_tasks IN ACCESS EXCLUSIVE MODE` and `docker pause postgres` shorter than declared tolerance (`O < fault < T < RB`; calibrated at `default-bounds` 45s vs `O=35s`, `T=60s`, `RB=95s`; `fast` runs 6s and reports `INCONCLUSIVE` when passing because `T=8s <= O=17s`) (`L4/below-tolerance`) — proves no fail-closed stop, blocked runner beats cancel within `[I - 0.25s, I + E]` with `cancel_to_reply = max(0, (gone_epoch - query_start_epoch) - I)` (includes 50ms poll lag), zero beats during fault, and resumption after lock/pause ends | Python | Yes (`default-bounds`) |
| L24-no-loss | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion (`pg_promote(true, 30)`) strictly inside `[0, D)` of independent per-kind sync commits (plain send, keyed send, task end, workflow advance) under profile-derived `pg-repl` latency toxic `D = min(2500ms, end_write_deadline - 350ms)` (`650ms` on `fast`, `2.5s` on `default-bounds`) + paired async control (`synchronous_standby_names=''` losing `4/4`) (`faults/tier2/compose.yaml`; `P13/short-failover`) — proves pre-kill `sync_state='sync'` with exact `FIRST 1 (pg_standby)` and flushed LSN, every sync ack waiting `>= 0.8 * D` (vs `< 0.48 * D` and lost under async), timeline advance `>= 2` via `pg_walfile_name(pg_current_wal_lsn())`, zero lost sync commits, held ends stored once after restore on the promoted standby, and in-flight diamond phase-2 completing once per node | Python | Yes (`default-bounds`) |
| L24-deadline-below-rtt | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion under `pg-repl` latency toxic `D_above = end_write_deadline + 2500ms` (`3.5s` on `fast`, `32.5s` on `default-bounds`) strictly above the profile's end-write deadline (`faults/tier2/compose.yaml`; `P13/short-failover`) — observes `perennial_complete_tasks_fused` entering `SyncRepWaitForLSN`, lets `WorkDeadline` cancel + replay run (`perennial_finalize_retries_total{stage="phase1_persist"} >= 1`), `SIGKILL`s primary before `D_above` elapses, proves the worker never emits `AttemptRecordCompleted` for an un-replicated end, keeps `perennial_finalize_held_ends >= 1` pre-kill, and flushes the held end once with exact result after standby promotion with `0` worker restarts | Python | Yes (`default-bounds`) |
| L24-regain | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with derived worker outage in `(O + margin, T)` (`faults/tier2/compose.yaml`; `L4/regain`) — proves both `worker` and `reaper` survive (`0` restarts) and regain liveness locks at strictly greater generations within derived `RB` on `default-bounds` (`O=35s`, `T=60s`); `fast` (`T=8s <= O=17s`) reports `INCONCLUSIVE` when healthy | Python | Yes (`default-bounds`) |
| L24-owner-gone | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with `reaper` repointed first while `worker` remains cut past `check_interval + margin` inside `(O + margin, T)` (`faults/tier2/compose.yaml`; `L1/failover`) — proves `public.perennial_unheld_worker_owners` call delta `>= 1` on the promoted standby (from a verified zero baseline with zero prior worker/reaper clients; note: `-c track_functions=pl` is enabled on both PostgreSQL containers in `faults/tier2/compose.yaml`), zero `OWNER_GONE` recovery, and `worker` liveness regain with a newer generation on `default-bounds`; `fast` reports `INCONCLUSIVE` when healthy because `T <= O` | Python | Yes (`default-bounds`) |
| L25-no-loss | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion strictly inside `[0, D)` of independent per-kind sync commits (plain send, keyed send, task end, workflow advance) under profile-derived `pg-repl` latency toxic `D = min(2500ms, end_write_deadline - 350ms)` + paired async control (`synchronous_standby_names=''` losing `4/4`) across a worker partition `>= exit_upper_bound_s` (`faults/tier2/compose.yaml`; `P13/long-failover`) — proves zero lost sync commits (including pre-failover workflow/tasks) and held-end tasks accounted for with 1 attempt each | Python | Yes (`default-bounds`) |
| L25-past-bound | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with `worker` holding only ended bodies partitioned `>= exit_upper_bound_s` (`faults/tier2/compose.yaml`; `L5/past-bound`) — proves `worker` stops itself with exit `5` in derived `[exit_lower, exit_upper]` (`0` restarts) while old primary remains fenced, and the repointed `reaper` container declares it dead after `death_span` and recovers held-end tasks as `FAILED/ATTEMPT_LOST_WITH_WORKER` (`1` attempt, recorded by recovery) strictly after worker exit `5` and after `pg_promoted_epoch + death_span` on PostgreSQL's single clock | Python | Yes (`default-bounds`) |
| L55-worker-lives | An asynchronous standby takes over without the ends of four attempts, and the worker process that ran them lives on (`faults/tier2/compose.yaml`; `P13/lost-end-living-worker`): it ends them as lost, a fifth attempt that still runs ends once | Python | No |
| L55-worker-stops | The same loss, and SIGTERM to the worker while the attempts are begun on the new primary: they end at its stop, and its row says that it stopped | Python | No |
| L55-nothing-lost | Known good of `L55`: the promoted standby has every end | Python | No |
| L36 | Downstream `reset_peer` on worker finalize bursts (`ISOLATED`, `SHARED_ASYNC`, `SHARED_THREAD`, 64-row batch) and multi-mode diamond workflow phase-2 replies | Python | No |
| L37-rust-L2 / L37-ts-L2 | Rust and TypeScript worker images: `SIGKILL` during finalize commit (`L2/kill-in-finalize`) | Rust, TypeScript | No |
| L37-rust-L3-start / L37-ts-L3-start | Rust and TypeScript worker images: downstream `reset_peer` hitting `perennial_start_attempt` reply after commit (`R8/clients`); proven via `perennial_finalize_unstarted_released_total{from="running"} >= 1` and `claim_count >= 2` | Rust, TypeScript | No |
| L37-rust-L3-claim / L37-ts-L3-claim | Rust and TypeScript worker images: downstream `reset_peer` on `claim_pass` reply (`R8/lost-claim-reply-clients`) | Rust, TypeScript | No |
| L37-rust-L5 / L37-ts-L5 | Rust and TypeScript worker images: parent `SIGSTOP` with live children across all execution modes (`L17/clients`) | Rust, TypeScript | No |
| L38 | Worker parent `SIGKILL` after workflow phase-1 commit, before phase-2 (held by upstream latency toxic); peer reaper recovers after grace | Python | No |
| L39 | `db.refuse` on worker proxies longer than `workflow_recovery_failure_limit` reaper check intervals across 8 diamond workflows | Python | No |
| L39B | No task claimed before the liveness lock is regained after a `db.refuse` outage longer than `liveness_regain_bound_s` (verified via public `/livez`, `/readyz`, and `/metrics`) | Python | No |
| L40 | Side client saturates PostgreSQL `max_connections` (`SQLSTATE 53300`) below `W` (no lost end, retryable send errors, no premature fail-closed) and past `W` (fail-closed + zero-overlap recovery after release) | Python | No |
| L44-net-cut | `docker network disconnect` of a direct-connected worker (`worker-direct` -> `postgres:5432`) with PostgreSQL server keepalives off and on; proves held child stops before reconnect and before attempt 2 starts, fail-closed exit, and single fenced commit | Python | No |
| L44-silent-peer | `docker network disconnect` of a direct-connected worker (`worker-direct` -> `postgres:5432`) comparing server keepalives off (advisory lock held, stale-heartbeat recovery window) vs on (server drops session and releases lock within derived bound; earlier recovery on `default-bounds`) | Python | Yes (`default-bounds`) |
| L44-socket | `docker network disconnect` of a direct-connected Python `Perennial` client (`client-direct` -> `postgres:5432`) proving active-write (`DEFAULT_TCP_USER_TIMEOUT_MS`) and idle-socket (`tcp_keepalives` + `DEFAULT_TCP_USER_TIMEOUT_MS`) dead-socket detection | Python | No |
| L45 | Worker container Linux CFS CPU quota (`0.25 vCPU`) with 4 concurrent CPU-bound `ISOLATED` children (no false fail-closed; runner beat lateness recorded) | Python | No |
| L47-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Upstream `reset_peer` on `COMMIT` after `send_in` before the server receives `COMMIT`, one row per driver across Python (`psycopg`, SQLAlchemy), Rust (`sqlx`, `tokio-postgres`), and TypeScript (`pg`, `postgres.js`; `O22p/conn-lost-before-commit`) — while the transaction is open, `pg_stat_activity` shows one backend of it, `idle in transaction`, from the Toxiproxy address; isolates the connection error to `COMMIT` (a committed order row after it is INCONCLUSIVE: the reset did not cut before `COMMIT`), proves atomic rollback (`0` `fault_send_in_orders` rows, `CommandNotRecorded`, `0` tasks), and verifies idempotent retry + replay (a lost connection in the replay is INCONCLUSIVE) | Python, Rust, TypeScript | No |
| L48-send-in-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Downstream `reset_peer` on `COMMIT` after `send_in` plus paired per-driver upstream-reset uncommitted control across Python, Rust, and TypeScript (`O22p/send-in-lost-commit-reply`) — proves one backend of the transaction, `idle in transaction`, from the Toxiproxy address while it is open, isolates the connection error to `COMMIT`, verifies backend exit before retry, proves `parse_command_id` + `command_result` recovers `CommandApplied(TaskEnqueued)` (toxic firing on the `COMMIT` reply is inferred indirectly from active toxic read-back + `COMMIT` connection error + committed pre-retry order row), proves keyed retry replays `TaskKeyReplayed` with one task per key, and confirms uncommitted control returns `CommandNotRecorded` (an operational error of the control never hides a RED of the main steps) | Python, Rust, TypeScript | No |
| L48-rerun-in-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Downstream `reset_peer` on `COMMIT` after `rerun_task_in` on a seeded failed source task (`retain_rerun_input_default=True`) plus paired per-driver upstream-reset uncommitted control across Python, Rust, and TypeScript (`O22p/rerun-in-caller-tx-lost-commit-reply`) — proves one backend of the transaction, `idle in transaction`, from the Toxiproxy address while it is open, isolates the connection error to `COMMIT`, verifies backend exit before retry, proves `parse_rerun_command_id` + `command_result` recovers `CommandApplied(RerunEnqueued)`, proves keyed retry replays `RerunKeyReplayed` (2 tasks total: source + rerun) and rerun executes to `COMPLETED`, and confirms uncommitted control returns `CommandNotRecorded` (an operational error of the control never hides a RED of the main steps) | Python, Rust, TypeScript | No |

| L50-signals / L50-signals-async | `SIGKILL` of the primary after six accepted signals to suspended durable runs, and promotion of the standby (`faults/tier2/compose.yaml`). `L50-signals`: synchronous standby, each signal is taken once by its run on the promoted standby. `L50-signals-async`: the control, replication asynchronous and cut before the signals, each run still waits after the promotion | Python | No |
| L51-two-primaries | Promotion of the synchronous standby while the old primary lives, takes a write with `synchronous_commit = local` and serves a worker: the worker acknowledges no end there and stops itself with exit `5` inside `exit_upper_bound_s`, and each run ends once on the new primary | Python | No |
| L52-server-kill | `SIGKILL` of the PostgreSQL server while the end statement of two tasks waits inside it behind a held row, then a start on the same data: the end was not committed at the kill, and the worker stores each result once with one attempt | Python | No |
| B1 | Synchronous streaming standby stopped, then cut by the `pg-repl` proxy, held under steady sends, claims, task ends and durable workflow steps on live workers (`default-bounds` and `fast` profiles, measured on `fast`): every tracked worker end-write and producer `SyncRep` waiter cancels within `[stated deadline - tolerance, deadline + E]` on the server clock (worker end-write deadline from the profile, producer call deadline 1 s), tasks/sends return typed outcomes or `MaybeSent`/`MaybeStarted` after the standby returns, staged task ends and durable workflow advances complete once after each return, live workers stay up with 0 restarts, and a final fenced failover to the promoted standby keeps every acknowledged task and workflow with its exact result, passes the shared invariants and the history check (session-pool writes with the 30 s caller bound may commit after the standby returns inside the hold) |
| B6 | `libfaketime` steps PostgreSQL across UTC leaf boundaries, close skew and retention drop horizons with daily and two-day retention classes: interval schedules fire across the boundary with unique deterministic fire IDs and no lost or doubled slot; a due fire whose daily leaf range is held closed defers then fires once after coverage opens the range; a range holding an open graph run and its open child is not closed or dropped while a closed class range closes and drops with its rows gone after its period; the held run completes once with workers alive |
## Black-Box Rules

- Fault rows drive public APIs (`TaskHandle`, `WorkflowHandle`, `Perennial`, `perennial.monitoring`) and real processes.
- Fault-trigger proof and per-row verdict counting use public APIs and external observables only (`perennial.monitoring`, `TaskHandle` / `WorkflowHandle`, worker `--metrics-listen` `/livez` / `/readyz` / `/metrics`, `pg_stat_activity`, `pg_locks`, Toxiproxy proxy state, container exit codes, `/proc/<pid>/status`, the glibc `mallinfo2()` counters that the fault app samples in its own worker parent (`L49`), and external marker/fenced tables).
- No verdict reads internal log strings. Container logs (`DockerCtl.diagnostic_logs`) are captured strictly as diagnostic artifacts under `out/logs/` and startup error messages.
- No custom white-box decoders of internal binary/JSON columns: attempt history and task/workflow state are read via `perennial.monitoring`.
- **Single-host clock assumption:** Wall-clock comparisons between worker task markers (`ts_wall`) / PostgreSQL timestamps (`attempt.started_at`, `completed_at`, `failed_at`) and runner timestamps (`L1-refuse`, `L1-blackhole`, `L1-pause`, `L1-modes`, `L7`, `L16`, `L17`, `L38`), and the parent memory samples (`ts_wall`) against the window marks of the `L49` harness, assume all containers share one Docker host kernel clock (`CLOCK_REALTIME`).
- **L39 reaper-interval observability bound:** With `pool_size >= 2`, the reaper's advisory gate (`run_under_gate`) skips intervals as `GatedPass::Unavailable` when PostgreSQL refuses connections and does not increment `perennial_recovery_pass_failures_total`. L39 therefore proves elapsed reaper check intervals via wall-clock outage duration, zero worker DB backends, and live worker `/livez`, rather than a per-pass failure counter. In both `fast` (`30s > 25s`) and `default-bounds` (`900s > 95s`), L39's outage also exceeds `liveness_regain_bound_s`, and L39 requires zero fail-closed restarts after restore.

## Permitted Direct Database Reads

Every remaining direct SQL query in `faults/tier1/` and `faults/tier2/` is listed below with its reason; any unlisted internal table read is a defect:

| File | Function | Tables / Catalogs | Reason |
| --- | --- | --- | --- |
| `harness/db.py` | `wait_postgres`, `probe_postgres_liveness`, `install_ddl_guard`, `read_ddl_events`, `remove_ddl_guard`, `ensure_external_tables`, `truncate_all` | `perennial_*`, `fault_*`, `pg_event_trigger`, `SELECT 1` | Harness test-isolation setup, cleanup, closed-result paused-server protocol liveness probe (`L1-pause`, `L15-*-pause`), and `ddl_command_start` zero-DDL event trigger proof (`L15-*-{cold,refuse,pause}`) |
| `harness/db.py` | `fetch_external_write_summary`, `count_send_in_orders` | `fault_fenced_*`, `fault_unfenced_writes`, `fault_send_in_orders` | External harness side-effect tables (user-domain store under test, including transactional caller-DB orders in `L47-*` and `L48-*`) |
| `harness/db.py` | `list_app_backend_pids`, `wait_for_app_connection`, `wait_app_backends_gone`, `find_worker_listen_backends`, `wait_listen_backends_gone`, `terminate_backends`, `terminate_app_backends`, `terminate_app_backends_and_wait`, `list_advisory_lock_backend_pids`, `fetch_pg_clock_epoch`, `has_waiting_lock_on_table`, `list_table_lock_waiters`, `has_granted_table_lock`, `ensure_hog_backends_cleared`, `ConnectionExhaustionHog` | `pg_stat_activity`, `pg_locks`, `pg_settings`, `clock_timestamp()`, `SHOW max_connections`, `SHOW superuser_reserved_connections`, `LOCK TABLE perennial_heartbeats IN EXCLUSIVE MODE` | PostgreSQL system catalogs, lock acquisition (zero row reads), and server clock used as external observables for backend readiness, dropped-connection/backend proof (`L36`, `L39`, `L39B`, `L44-socket`, `L47-*`, `L48-*`), `LISTEN` disconnect proof (`L16`), lock contention and beat cancel-to-reply / finalize span-end proofs (`L1-lock`, `L17`, `L22`), server-counted `max_connections` saturation and hog cleanup (`L40`), and server-keepalive advisory lock release and same-clock timestamps (`L44-net-cut`, `L44-silent-peer`) |
| `harness/db.py` | `list_live_worker_liveness_rows` | `perennial_worker_liveness`, `pg_locks` | Harness setup/cleanup and sole-worker pre-dispatch verification (`L6-*`) |
| `harness/db.py` | `read_server_tcp_keepalives`, `configure_server_tcp_keepalives`, `reset_server_tcp_keepalives` | PostgreSQL server GUCs (`ALTER SYSTEM` / `SHOW tcp_*`) | Server-side TCP keepalive fault configuration and verification in `L44-net-cut` and `L44-silent-peer` (`server_keepalive_off` vs `server_keepalive_on`); `ALTER SYSTEM` modifies `postgresql.auto.conf` of the shared Compose PostgreSQL server and is reset and verified back to defaults in `finally` and between every row |
| `harness/db.py` | `fetch_runner_heartbeat_timestamps` | `perennial_heartbeats` | Per-task `role = 'runner'` heartbeat `sent_at` timestamps (PostgreSQL `NOW()` clock, 1-hour leaf retention floor) used in `L5-{after-beats,before-first-beat}-*`, `L22`, and `L45` to prove initial/pre-lock runner beats, `>= 3` vs `0` runner beats before `SIGSTOP`, zero beats during below-tolerance faults, prompt beat resumption, and beat gap/lateness under container CPU starvation (no public monitoring API exposes raw heartbeat series) |
| `harness/db.py` | `fetch_live_finalizing_at_set` | `perennial_attempt_queue` | Diagnostic metric in `L2` (public `TaskDetail` already drives the pre-commit `RUNNING` trigger check) |
| `harness/db.py` | `fetch_phase2_pending_count` | `perennial_wake_up_queue` | Trigger observation in `L4` and diagnostic metric only in `L36` and `L38` (`L36` and `L38` verdicts use public `perennial.monitoring` node/task states and timestamps; no public API exposes the internal pending queue) |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-1) | `perennial_attempt_queue`, `perennial_task_run_ends` | Persisted task end uniqueness check: one end row per task run and no live attempt-queue row after the end |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-3) | `fault_fenced_committed`, `fault_fenced_state` | External fenced-store double-write check |
| `harness/invariants.py` | `check_all_invariants` (INV-4) | `perennial_workflow_runs`, `perennial_wake_up_queue`, `perennial_attempt_queue`, `perennial_workflow_run_open_waits`, `perennial_workflow_run_wake_ups`, `perennial_workflow_run_steps`, `perennial_workflow_run_step_outcomes`, `perennial_workflow_run_wait_answers`, `perennial_run_change_waiters` | Persisted workflow run terminalization and open-work cleanup check (durable graph and durable function runs) |
| `tier2/harness/replication.py` | `fetch_sync_replication_snapshot`, `wait_sync_standby_ready`, `wait_sync_standby_absent`, `wait_async_standby_ready`, `set_primary_synchronous_standby_names`, `fetch_node_role_and_timeline`, `promote_standby`, `fetch_worker_liveness_rows`, `fetch_schema_plpgsql_function_calls`, `fetch_app_backend_pids`, `has_non_heartbeat_sync_rep_waiters`, `has_sync_rep_waiter_matching`, `fetch_sync_rep_waiter_sample`, `fetch_sync_rep_waiter_sample_on_cursor` | `pg_stat_replication`, `pg_current_wal_flush_lsn()`, `pg_walfile_name(pg_current_wal_lsn())`, `pg_control_checkpoint()`, `pg_is_in_recovery()`, `pg_promote(true, 30)`, `pg_locks`, `perennial_worker_liveness`, `pg_stat_user_functions`, `pg_stat_activity`, `now()` | Multi-node synchronous vs asynchronous replication readiness, strict standby absence/return verification (`L27-*`), server-clock `SyncRep` waiter cancellation and cancel-to-reply timing (`L27-*`), standby promotion, WAL-file timeline advancement proof, advisory liveness lock generation verification, schema-qualified `public.perennial_unheld_worker_owners` read count, `SyncRep` commit wait/completion proof (`L24-deadline-below-rtt`, `L24-*`, `L25-*`, `L26`, `L27-*`), and leftover backend cleanup (`L24-*`, `L25-*`, `L26`, `L27-*`, `L28-*`) |
| `tier2/harness/wire_tap.py` | `fetch_pgbouncer_pool_stats` | PgBouncer admin console `SHOW POOLS` (database `pgbouncer`, not PostgreSQL) | `L49-*` diagnostics: waiting clients and the longest wait of the `perennial_faults` pool at the repoint and their peak in the flush window; the readiness check of `pgbouncer-l49` at setup. No verdict reads it: `maxwait < I` holds by configuration |
| `tier2/harness/pgbouncer.py` | `fetch_pgbouncer_admin_snapshot`, `wait_pgbouncer_ready` | PgBouncer admin console (`SHOW CONFIG`, `SHOW PEERS`) | Source-level verification of `pool_mode=transaction`, `peer_id`, and `[peers]` membership across peered and unpeered PgBouncer instances (`L28-peered`, `L28-unpeered`) |
| `tier2/tests/test_l28_pgbouncer_cancel.py` | `_acquire_tasks_exclusive_lock`, `_count_tasks_lock_waiters`, `_count_task_rows_by_id` | `LOCK TABLE perennial_tasks IN ACCESS EXCLUSIVE MODE`, `pg_locks` / `pg_stat_activity`, `SELECT count(*) FROM perennial_tasks WHERE id = %s` | Fault injection holding an exclusive lock on `perennial_tasks`, server-level proof that the blocked send enters and clears/persists in `pg_locks`, and zero-row-committed confirmation after lock release (`L28-peered`, `L28-unpeered`) |
| `tier2/harness/faketime.py` | `fetch_pg_clock_epoch`, `fetch_pg_postmaster_start_time`, `fetch_schedule_slot_rows` | `clock_timestamp()`, `pg_postmaster_start_time()`, `perennial_task_runs`, `perennial_task_names`, `perennial_schedule_names`, `perennial_task_run_ends`, `perennial_schedule_slot_task_id(...)` | Server-clock jump proof and single-clock kill-time brackets without PostgreSQL restart (`L19-claim-loss`, `L19-db-forward`, `L19-schedule-slot`), plus exact live + history scheduled-slot uniqueness and deterministic slot-ID audit for `L19-schedule-slot` |
| `tier2/harness/lost_end.py` | `read_begun_runs`, `read_open_turns`, `read_worker_row`, `read_task_end` | `perennial_attempt_queue`, `perennial_wake_up_queue`, `perennial_workers`, `perennial_task_run_ends`, `perennial_error_codes` | `L55-*`: the public API does not show which worker holds a begun attempt, nor the beats of a worker, and before the failover ends the rows read the standby |
| `tier2/tests/test_l55_lost_end_of_a_living_worker.py` | `_start_asynchronous_cluster`, `_replicated` | `ALTER SYSTEM`, `pg_current_wal_flush_lsn()`, `pg_last_wal_replay_lsn()` | `L55-*`: makes the standby asynchronous, and waits until it has every commit |
| `tier2/tests/test_partition_lifetimes.py` | `_worker_row_alive`, `_read_ranges`, `_read_schedule_state`, `_schedule_fire_refusal_count`, `_open_child_task_count`, `_open_child_task_id`, `_wait_for_open_ranges`, `_retention_class_id`, `_run_retention_class`, `_hold_leaf_ddl_lock`, `_release_leaf_ddl_lock` | `perennial_workers`, `perennial_partition_ranges`, `perennial_retention_classes`, `perennial_schedule_state`, `perennial_schedule_names`, `perennial_schedule_fire_refusals`, `perennial_task_runs`, `perennial_task_run_ends`, `perennial_task_names`, `perennial_workflow_runs`, `pg_try_advisory_lock` | Partition boundary row: live worker registration, range states and close/drop records, schedule deferred state and slot grid audit, open child/run row presence, and the partition DDL advisory lock held to keep one daily leaf closed during the deferred-fire proof |
| `tier2/tests/test_sync_replication_under_load.py` | `_sample_loop_sync`, `_sample_waiters`, `_lsn_caught_up`, `_verify_history`, `_wait_held_ends_drained` | `pg_stat_activity`, `pg_locks`, `pg_class`, `now()`, `pg_current_wal_flush_lsn()`, `pg_last_wal_replay_lsn()`, `perennial_task_runs`, `perennial_task_run_ends`, `perennial_workflow_runs` | Synchronous standby under-load row: server-clock `SyncRep` waiter sampling by application name and end-write table lock, failover LSN caught-up check, acknowledged-run history check and end-path held-ends gauge |

Note: INV-2 (attempt bounds/density), INV-6 (keyed send replay and `ScheduleStateInfo`), `L3` reclaim counts, `L4` workflow task lists, and `L9` subcase task counts all run strictly through public `Perennial` and `perennial.monitoring` APIs.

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
  The calibration entries below that name exit code `79` or `WORKER_CRASHED` are measurements of
  the 0.8 line. In 0.9.0 a worker that stops itself exits with `5`, and the attempt ends with
  `ATTEMPT_LOST_WITH_WORKER`, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` or
  `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`.
  - **Calibrated `default-bounds` `L1-refuse`, `L1-blackhole`, `L1-pause`, `L1-modes` (`GREEN`):**
    all 11 sub-cases survive finalize outages within `tolerate(60s, 256 MiB)` with
    public `attempt.started_at` / `completed_at` window proof, worker `/metrics`
    `perennial_finalize_held_ends >= 1` (`64` on `batch64`), per-task stored result
    equality, `1` attempt per task, `0` worker restarts, and verified clean teardown
    (`refuse`: 2s control `1.19s`, 5s `1.40s`, 30s `1.43s` DB flush after restore;
    `blackhole 30s`: `held_ends=1` at `20.17s` for `9.93s`, flush `0.61s`;
    `pause 30s`: `held_ends=1` at `20.18s` for `10.40s`, flush `0.05s`, finalize
    survival only — general statement-deadline checks are separate;
    `SHARED_ASYNC` / `SHARED_THREAD` 2s controls & 5s and `64/64` batch ends
    flush in `1.15s`–`1.44s`).
  - **Calibrated `default-bounds` `L1-lock` (`GREEN`):**
    `LOCK TABLE perennial_tasks IN ACCESS EXCLUSIVE MODE` at `ISOLATED` finalize held for
    `120.17s >= 120s` (`95s` derived `EndWriteSpan` `min(RB, F)` + `25s` named margin,
    strictly below `150s` `fail_closed_window`): `perennial_complete_tasks_fused` blocked
    at `+10.114s` (`perennial_mark_finalizing` also observed blocked), `perennial_finalize_held_ends`
    peaked at `1` and returned to `0` in `95.007s` (`[93.5s, 109s]`, `447/447` scrapes ok),
    `perennial_finalize_span_ended_total` incremented by `+1`, public
    `AttemptRecorded(AttemptRecordEndWriteSpanEnded(last_send='ROW_UNCHANGED'))` fired inside
    the lock window at `record_duration_s=95.008s` (`fast`: `lock=50.206s >= 50s`,
    `held 1->0` `25.158s`, event `25.04s`), worker stayed alive across head (`113/113`,
    `pre=98`/`post=15`) and tail (`178/178`) `/livez` probes (`0` exits, `0` restarts,
    `/livez` + `/readyz` 200, completed a follow-up `fault_echo` task with `reaper` stopped),
    and recovery (`recorded_by=recovery`, attributed via `perennial_recovery_tasks_total{action="running_failed"}`
    to `worker` `+1` / `reaper` `0`) marked the abandoned attempt `FAILED (WORKER_CRASHED)`
    at `+180.217s` (`<= 375s`, exact PostgreSQL clock, `fast`: `+0.161s`) with `1` attempt only
    (no second attempt; child-exit/overlap check not exercised).
  - **Calibrated `default-bounds` `L44-silent-peer` (`GREEN`):**
    `server_keepalive_off` holds the advisory lock past recovery and recovers
    at `300.12s` (within `[270s, 330s]`, `exit=79@91.75s`, `stop_to_a2=213.493s`);
    `server_keepalive_on` releases the lock at `7.96s` (`<= 21.0s`) and recovers
    at `150.03s` (within `[110s, 191s]`, `150.09s` faster than OFF,
    `exit=79@91.83s`, `stop_to_a2=63.317s`) with zero overlapping attempts.
  - **Calibrated `default-bounds` `L20` (`GREEN`):**
    `SIGTERM` at `1.03s` into a `15.09s` `db.refuse` outage with 4 `ISOLATED` held ends;
    worker entered stopping state (`live: the worker stops` / `not ready: the worker stops`),
    kept `perennial_finalize_held_ends=4` at SIGTERM and before restore, committed `4/4` exact
    results (`1` attempt each, `recorded_by=worker`) after restore and before exit, and exited
    `0` in `15.63s` (`<= 662.5s` derived `worker_stop_bound`, `1.58s` after restore, `0` restarts).
  - **Calibrated `default-bounds` `L22` (`GREEN`; tolerance separation proven at `default-bounds` only):**
    `O = 35s < 45s < T = 60s < RB = 95s` separates tolerance ride-through from the no-tolerance
    regain overhead `O`. On `fast` (`T = 8s <= O = 17s`), no fault duration can lie strictly
    between `O` and `T`, so `fast` runs `6s` (`> CANCEL_REQUEST_BOUND=5s`, `< T=8s`), reports
    `RED` on any real fail-closed/cancel/resume defect, and reports `INCONCLUSIVE`
    (`calibrated=False`) when otherwise passing. Note: `cancel_to_reply` is measured as
    `max(0, (gone_epoch - query_start_epoch) - I)` from 50ms `pg_locks` polling (includes poll
    latency and assumes statement deadline `= I`); `db.pause` uses
    `expected_unpause_pg_epoch = pg_pre_pause_epoch + actual_pause_s` with clock inset and a
    loose resume upper bound `E + min(5s, I) + margin` (`13s` fast, `18s` default-bounds).
  - **Calibrated `default-bounds` `L5-{after-beats,before-first-beat}-{isolated-retryable,isolated-default,shared-async,shared-thread}` (`GREEN`):**
    with child run leases active (`W=150s`, derived upper bound `<= 152.75s` from
    `W + FAIL_CLOSED_KILL_MARGIN_MS + poll + slack`, `running_stale=300s`), all 8
    independent mode-suffixed rows are `GREEN` on both `fast` (`137.80s` total) and
    `default-bounds` (`740.62s` total) with `0` invariant violations, exact `/proc/<pid>/stat`
    zombie exit code `83` (`RUN_LEASE_ENDED_EXIT_CODE`), zero attempt-1 overlap or resume,
    and immutable attempt-1 history after `SIGCONT`: `L5-after-beats-*` (`414.92s–414.98s`,
    `3` runner beats per task before `SIGSTOP`, zero attempt-1 beats while stopped) sees all
    four children self-exit with code `83` at `150.022s–150.157s` inside `[146.645, 152.75]s`,
    DB-clock `gap_to_att2=159.515s–159.574s`, and exact `post_SIGCONT` exit `79` (`running=False`,
    `restarts=0`, `dt=0.3s`); `L5-before-first-beat-*` (`323.67s–323.72s`, `1.0s` hold after
    run frames, `0` runner beats in `perennial_heartbeats`) sees all four children self-exit
    with code `83` at `148.479s–148.913s` inside `[145.615, 152.75]s`, DB-clock
    `gap_to_att2=159.439s–159.854s`, and exact `post_SIGCONT` exit `79` (`running=False`,
    `restarts=0`, `dt=0.26s`).
  - **Calibrated `default-bounds` `L6-isolated` and `L6-shared-async` (`GREEN`):**
    two independent rows on the dedicated `worker-oom` container (`mem_limit=1024m`, `swap=0`,
    `memory.oom.group=0`, baseline RSS `~309–336 MiB`, `35s` OOM watchdog, `20.25s` derived
    immediate crash bound, `265s` total row bound; pre-flight safety gate verifies Linux cgroup v2,
    hard memory cap, zero swap, `memory.oom.group=0`, and sole active worker in Docker and
    `perennial_worker_liveness`, returning `NOT_EXERCISED` if unmet):
    - `L6-isolated` (`6.62s` on `default-bounds`, `6.91s` on `fast`): kernel cgroup OOM
      (`oom_kill=+1`, `oom_group_kill=0`) kills the rogue `ISOLATED` child -> `FAILED
      (WORKER_CRASHED)` in `1.70s` (`fast`: `1.632s`, `<= 20.25s`, `1` attempt, `1`
      `started_at`, `1` harness start marker, `recorded_by=worker`,
      `perennial_worker_children_replaced_total{execution="ISOLATED"}=+1`), all `3/3` healthy
      siblings stay `RUNNING` and complete with exact values on their unchanged original PIDs,
      and follow-up `fault_echo` succeeds.
    - `L6-shared-async` (`5.82s` on `default-bounds`, `5.86s` on `fast`): kernel cgroup OOM
      (`oom_kill=+1`, `oom_group_kill=0`) kills the co-located `SHARED_ASYNC` child -> all `4/4`
      seats fail `FAILED (WORKER_CRASHED)` in `<= 2.03s` (`fast`: `<= 2.065s`, `<= 20.25s`, `1`
      attempt, `1` `started_at`, and `1` harness start marker each, `recorded_by=worker`,
      `SHARED_ASYNC` replacement `+1`), and follow-up `SHARED_ASYNC` task completes on a new
      child PID (`37 -> 190`; `fast`: `36 -> 177`).
    - In both rows, the worker parent stays `RUNNING` with unchanged container/parent PID, `0`
      restarts, `3/3` `/livez` HTTP 200 (`0` non-200, `0` probe failures), and post-test
      `/livez` + `/readyz` HTTP 200 (on Linux cgroup v2 `containerd` sets Docker
      `State.OOMKilled=True` when any child OOMs even while the container stays running, so
      parent survival is verified via `Running=True`, unchanged container PID, and
      `/proc/<parent_pid>/status`).
  - **Calibrated `default-bounds` `L21` and `L7` (`GREEN`; recorded owner-gone span):**
    the reaper judges each owner by its recorded `regain_bound + OWNER_GONE_MARGIN`
    (`core/worker/src/worker/recovery/owner_gone.rs`), matching `timing.owner_gone_span_s` (`40s` on
    `fast`, `110s` on `default-bounds`). `L21` is `GREEN` on both profiles: on `fast`
    (`RB=25s`, `owner_gone_span=40s < running_stale=50s`), worker exits `79` at `20.88s` and
    both tasks recover as `OWNER_GONE` at `+20.85s/+20.87s` after exit (`40.70s/40.72s` after
    `liveness_lock_free_since`, `0/2` `BEAT_AGE`); on `default-bounds` (`RB=95s`,
    `owner_gone_span=110s`), worker exits `79` at `91.00s` and both tasks recover as
    `OWNER_GONE` at `+59.03s/+59.05s` after exit (`120.14s/120.16s` after
    `liveness_lock_free_since`, `0/2` `BEAT_AGE`). `L7` on `default-bounds` is `GREEN` with
    zero overlap (`blackhole`: `exit=79@91.99s`, `gap=63.433s`; `frozen_server`:
    `exit=79@91.88s`, `gap=155.986s`).
  - **Calibrated `default-bounds` `B1` and `fast` `B6` (`GREEN`):**
    `B1` (`test_sync_replication_under_load.py`, `108.5 s`): synchronous standby stopped then cut by the `pg-repl` proxy, each held `41.5 s` under steady sends, task claims, task ends and durable workflow starts; worker `SyncRep` end-write waiters had `2` and `4` bounded cancellations inside the `30 s` end-write deadline plus `E = 10 s`, producer waiters had `2` and `2` inside the `30 s` bound of a call (max waiter wait `30.0438 s` and `30.0358 s`), no over-deadline or early waiter, `10` sends and `5` workflow starts returned typed outcomes, staged ends and durable advances completed once after each return, `0` worker restarts, and the final fenced failover preserved `12/12` acknowledged tasks and `5/5` acknowledged workflows with exact results, shared invariants and the history check clean. The end-write deadline of the `fast` profile (`1 s`) is checked by `L27-task-end`. `B6` (`test_partition_lifetimes.py`, `115.62 s`): `libfaketime` stepped across 4 UTC leaf and retention boundaries; both schedules fired across the boundary with unique deterministic slots (`latest pre 5/post 2`, `catch-up pre 23/post 2`), the deferred fire in a held-closed daily range fired once after unlock, the closed two-day class range dropped with its rows gone, the open graph run and child range stayed open through its close and drop horizon, and the held run completed once with `0` worker restarts. Revert proof: restoring the range-close query without the live-work guard made `B6` `RED` (`range_closed_under_open_run`, `121.08 s`, `ranges_open=False`).

Both profiles use the same worker profiles: `fault-worker` runs 4 isolated
children, 1 shared async child of 64 seats and 1 shared thread child of 4 seats;
`fault-reaper` runs 2 isolated children, 1 shared async child of 4 seats and
1 shared thread child of 4 seats.

## Verdict Rubric

Defined authoritatively by the closed `Verdict` enum in `faults/tier1/harness/report.py` and applied consistently across all rows:

- **`GREEN`**: Fault trigger was proven (`fault_proof` non-empty), shared invariants passed (`0` violations), and the row's durability property held under its documented precondition (including when a negative control deliberately violates the precondition to verify why the safe API is required, as in L9 9C).
- **`AMBER`**: Fault trigger was proven (`fault_proof` non-empty) and shared invariants held (`0` violations), and the row's invariant holds only with a limit explicitly stated in the public docs at the cited `doc_limit_ref` (`path#heading-anchor`). An undocumented limit or open defect is **`RED`**, never `AMBER`.
- **`RED`**: Fault trigger was proven (`fault_proof` non-empty) and a durability invariant, shared invariant, or uncaught post-injection recovery/completion check failed, or an undocumented limit was observed.
- **`INCONCLUSIVE`**: The fault was injected, but external observables could not prove that it hit the required window or timing (e.g., L7 in `fast`, where `fail_closed_window - runner_heartbeat` is `24s <= 25s` derived `regain_bound`, so the liveness exit `5` cannot be deterministically isolated from the runner-heartbeat watchdog). Never reported as `GREEN`.
- **`SETUP_FAILED`**: Harness setup failed *before* fault injection started (pytest setup phase, injection-tool error, or invariant-check DB failure). Post-injection product exceptions record `RED`.
- **`NOT_EXERCISED`**: No run reached the fault (row not built, skipped due to an unmet host requirement, or a row precondition/retry budget did not reach fault injection).

## Shared Invariants

Every test runs the shared invariant checker (`faults/tier1/harness/invariants.py`)
after the workload settles. The checker reads the 0.9.0 tables:

1. Single task end: each task run has zero rows in `perennial_attempt_queue` and
   exactly one row in `perennial_task_run_ends`.
2. Dense bounded attempts: attempts per task run are at most `max_attempts` and
   numbered `1..N` across `perennial_attempt_queue`,
   `perennial_task_run_superseded_attempts` and `perennial_task_run_ends`.
3. External fence safety: at most one commit per task run in
   `fault_fenced_committed`, matching its `fault_fenced_state` row.
4. Workflow completion: no ended workflow run keeps a `perennial_wake_up_queue`
   row or an open `perennial_attempt_queue` step entry; no active workflow run
   with no work stays without a `perennial_wake_up_queue` row; expected workflow
   runs are terminal.
5. Closed worker exit codes: every worker exit code is in the redesigned
   `0..5` set (`CLEAN_STOP` `{0}`, `FAIL_CLOSED` `{1, 2, 3, 4, 5}`,
   `CLEAN_OR_FAIL_CLOSED` `{0, 1, 2, 3, 4, 5}`, `INJECTED_SIGKILL` `{137}`,
   or `BOOT_REFUSED` `{1}`).
6. Key, schedule and REFUSE limit uniqueness: keyed calls resolve to one run;
   schedule fire IDs are unique; every REFUSE limit holds at most `max_open`
   places and writes zero waiter rows.
7. Feed density: `perennial_feed_events` positions are dense from
   `max(1, dropped_below)` to `next_position - 1`, and each writing transaction
   owns one contiguous block.
8. Durable wake-ups: a durable function run that is active or ending has a
   queued wake-up, an open wait, or an open task or child step that will wake
   it; paused and quarantined runs are stopped and keep their frontier.
9. Durable waits: every durable sleep, wait or stop-steps step is resolved with
   no open wait, answer or change-waiter rows, or is open with an open wait row
   and a reason that resolves it (a timer, an open work member or a change
   waiter).
10. Durable segments: segment numbers are contiguous from the `NEW_SEGMENT`
    wake-ups, every step carries a segment without gaps, a sealed segment's
    steps are ended before the next segment begins, and the run has carried
    input state.
11. Child ownership: each child run names one parent step of kind 4 that names
    it, and an ended parent leaves no open child whose recorded policy is
    `CANCEL`.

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

The multi-node Tier 2 suite (`L24-no-loss`, `L24-deadline-below-rtt`, `L24-regain`,
`L24-owner-gone`, `L25-no-loss`, `L25-past-bound`, `L26`, `L53`, `L53-control`, `L19-claim-loss`, `L19-db-forward`,
`L19-schedule-slot`, `L27-task-end`, `L27-standby-lost`, `B21`, `B21-control`,
`L28-peered`, `L28-unpeered`, `L49-bytes-fill`, `L49-count-fill`, `L49-above-budget`,
`L49-past-span`) requires a Linux Docker host with access to the Docker socket and
runs on GitHub Actions via the unified `fault-plan` / `fault` matrix job in
`.github/workflows/group-verify.yml` whenever `fault_rows` selects `tier2`, `all`, or matching row
ids (e.g. `"L49-bytes-fill,L49-count-fill,L49-above-budget,L49-past-span"`; with `fault_profile` in `fast`, `default-bounds`, or `both`). Artifacts are written to
`faults/tier2/out/` (`report.json`, `report.md`, `logs/`). `L28-peered` and `L28-unpeered`
(`P12/cancel`) run two digest-pinned PgBouncer v1.24.1 transaction-mode pairs
(`pgbouncer-peer-1/2` with `[peers]`, `pgbouncer-nopeer-1/2` without peering) behind
`PgBouncerCancelRouter` (routing queries to peer 1 and `CancelRequest` packets to peer 2), proving
warm-connection reuse, SQLSTATE `57014` (`CoreServerError`) with zero committed rows and connection
discard under peering vs `OutcomeUnknown` (`CoreConnectionError`) within `P + E` and connection
discard without peering. `L49` runs 4 worker containers × 16 busy `SHARED_ASYNC` seats
through `pgbouncer-l49` and `l49-wire-tap` (a wire-level observer of the batch caps and of the
oversized sends per worker), verifying byte-fill gate closure at 8 held ends, count-fill at 16 held
ends, the memory bounds of each worker parent, no end given up at its span end in the short outages.
`L49-above-budget` returns one near-maximum result more than `HELD_ENDS_BYTE_BOUND` has room for:
the end past the bound is refused, and the worker stops with exit `5`. `L49-past-span` keeps the 4
workers cut past `self_stop_after`; in 0.9.0 the end-write span equals it, so every worker stops
with exit `5` within the bounds of `derive_l49_past_span_self_stop_window` (`fast`: 23 s to 27.75 s
after the cut; `default-bounds`: 119 s to 152.75 s), and no held end is acknowledged in the outage.
In both rows recovery ends each cut attempt once with `ATTEMPT_LOST_WITH_WORKER`. Not exercised by `L49`: `RECONNECT_RAMP` (16
seats cannot reach the surge threshold of 64 waiting rows; the core test
`worker::finalize_batch::tests::no_surge_flusher_starts_in_the_reconnect_ramp` pins it) and "no
claim while the gate is closed" (no claim can succeed in the outage, and the gate opens with the
first batch after the repoint). PgBouncer `maxwait < I` holds by configuration: `default_pool_size`
44 equals the workers' most client connections (4 × (parent pool 8 + runner heartbeat pool 1 +
child pool 2)); `SHOW POOLS` is recorded as diagnostics. A sampler thread of the fault app in each
worker parent (`tier2/app/l49_parent_memory.py`; never in a Perennial child) writes `VmRSS` of
`/proc/self/status` and the glibc bytes in use (`uordblks + hblkhd` of `mallinfo2()`) every 0.1 s
to `_events/l49_parent_memory_<hostname>.jsonl`; the harness keeps the lines of the PID that every
started task reports as its parent. The short-outage cases claim the growth of the worker parent
over its baseline (every seat busy, no end held) at three points: when holding (the last sample
before the repoint) `<= M + 16 x 256 KiB + R x 2 x S`, at the peak of the flush window `<=` that
`+ F x 2 x max(8 MiB, S) + P x 2 x 8 MiB` (the pool term only while each result fits a batch of
8 MiB), and, for results above 8 MiB (bytes-fill on `default-bounds`), after the drain `< one
result`; `S` = one result envelope, `R` = 1 child link, `F` = 2 flushers, `P` = 8 parent pool
connections (`derive_l49_parent_memory_bounds`). `default-bounds` claims `VmRSS`; `fast` claims
the bytes in use (with 4 MiB results glibc keeps freed blocks resident, so there `VmRSS` is
diagnostics). On `fast` a parent without `mallinfo2`, or whose bytes in use grew by less than 0.9 x
its peak held bytes when holding (a counter that does not see the held results), is INCONCLUSIVE
`heap_in_use_not_proven`; no L49 entry lists a `fast_inconclusive_reasons`, so the group judge
fails the job. The floor and the memory claims apply on `fast` only to a worker whose peak held
bytes reach `L49_HEAP_IN_USE_FLOOR_MIN_HELD_BYTES` (1,802,800 B): the largest growth of the bytes
in use beyond the held bytes, 180,280 B over 28 worker samples, divided by the floor margin 0.1.
A count-fill worker holds at most 16 x 64 KiB, so count-fill on `fast` makes no memory claim and
both series are diagnostics; the proof prints the claimed workers (`claimed=0/4`). The child RSS slope over the held count is diagnostics only: the child
reads its RSS when it builds the frame of an end, while that result is still alive. A `fault_proof`
that is RED names each failed claim with its worker (`worker-l49-3:span_ended`) or as
`row:<claim>`;
the wire audit counts the fused statements that the tap did not decode per cause
(`connection_ended`, `parameter_shape`). `report.json` records each held end that was not stored
once or that its worker gave up at the span end (`lost_held_ends`: task id, worker, final row
status, error code, attempts, `recorded_by`, and the `last_send` of its span-ended event), and for
`L49-past-span` the exit code and the time to the exit of each worker (`worker_stops`) with the
bounds of the row (`self_stop_window`). The `logs` folder keeps the timestamped logs of the 4 workers, PgBouncer and the wire tap of each
sub-case (`l49-<case>_<service>_full.log`).
`L19` steps the wall clock of `pg-faketime` (`libfaketime` with
`FAKETIME_DONT_FAKE_MONOTONIC=1`, `FAKETIME_NO_CACHE=1`, `FAKETIME_DISABLE_SHM=1`; with shared
memory on, the root stage of `docker-entrypoint.sh` creates a semaphore that the `postgres` stage
cannot open, and PostgreSQL never starts) forward past `running_stale_threshold_ms`
under 4-seat `ISOLATED` load and two recurring 5-second schedules, verifying lost-claim child stop
bounds, worker/reaper survival without false fail-closed, and schedule slot uniqueness.

## Unified Dispatcher (`faults/run`)

`faults/run` resolves and executes durability proofs defined in `faults/manifest.toml` across Rust core, Python, Rust, TypeScript, Tier 1, and Tier 2 fault rows:

```bash
faults/run --resolve-only
faults/run --guarantee <id> --i-understand-this-drops-databases
faults/run --client <python|rust|typescript> --i-understand-this-drops-databases
faults/run --all --i-understand-this-drops-databases
```

### Guarantee Ids

The `guarantee` of an entry is a promise id of `spec/model/promises.toml`, which has the text of the promise. The `cell` is `<guarantee>/<what the entry does>`. A promise id and a row id can look alike: `L4` in `--guarantee L4` is the promise, and `L4` in the table above is a row.

### Entry Forms

| Runner | `id` | Notes |
| --- | --- | --- |
| `pytest` | `<repo-relative file>::<node id>`, or `<repo-relative file>` | A parametrized test matches by prefix. A file with no node id runs all its tests, and one that fails makes the entry `RED`. |
| `cargo` | `<crate> --exact <test path>` | `cargo_target` is `lib` or a test file name. A crate of the root workspace is selected with `-p`. A crate outside it (`clients/rust/tests/worker`, `clients/rust/tests/e2e`) names `cargo_manifest`, the repo-relative path of its `Cargo.toml`, and is selected with `--manifest-path`. `cargo_target` is required to resolve. |
| `ts-e2e`, `ts-unit` | `<repo-relative *.test.ts file>::<test title>` | The title is the string or template literal of the `test(` call. A template title may be written as in the source (its `${...}` holes match anything) or as its static text before the first hole (a test made once per mode). `--ts-runtime bun` runs `bun test`; `--ts-runtime node` runs `node --test` and reports `NOT_EXERCISED` for a file that imports `bun:test`. |

### Resolving Cargo Entries

`--resolve-only` finds the test of a `cargo` entry in the Rust source text (`faults/runner/cargo_names.py`). It calls no `cargo` and builds nothing. `faults/tests_unit/test_manifest_links.py` uses the same function. It refuses an entry, with the file and the cause, when:

- the crate, the target or a feature of the entry does not exist, or the target has `harness = false`;
- a module of the test path is not declared or has no file;
- the function is not there, or has no `#[test]` and no `#[tokio::test]`. A name in a call of one of the `TEST_MACROS` is a test.

It does not evaluate `cfg` and does not compile. A name that passes and is no test of the build gives `SETUP_FAILED` when the entry runs.

### Safety Rules

- Executing proofs requires explicit opt-in (`--i-understand-this-drops-databases` or `PERENNIAL_FAULTS_OPT_IN=1`).
- The disposable PostgreSQL server URL is read strictly from `PERENNIAL_TEST_DATABASE_URL`, and the transaction-mode pooler URL strictly from `PERENNIAL_TEST_DATABASE_URL_TRANSACTION`. Legacy or fallback variables (`DATABASE_URL`, `DB_PASSWORD`, `HORSES_E2E_DB_URL`, `.env`, `localhost`) are never used and are stripped from every child environment.
- `PERENNIAL_PGBOUNCER_TEST=1` and `PERENNIAL_TEST_DATABASE_URL_TRANSACTION` are passed ONLY to entries that declare `requires = ["pgbouncer"]` and are always stripped for all other entries so non-PgBouncer suites run in fresh per-session `perennial_test_*` databases.
- Before executing any proof that requires PostgreSQL, `faults/run` connects to `PERENNIAL_TEST_DATABASE_URL` and refuses (exit `2`, `NonDisposableServerError`) if the server holds any database other than `postgres`, `template0`, `template1`, and `<prefix>*` (default `perennial_test_`, configurable only via `PERENNIAL_TEST_DATABASE_PREFIX`).

### Exit-Code Policy

- **`0`**: Default mode when every selected entry finishes `GREEN`, `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`; `--baseline` when no entry is `SETUP_FAILED`; `--resolve-only` when all runnable entries resolve.
- **`1`**: Default mode when any entry is `RED` or `SETUP_FAILED`; `--assert-all-green` when any entry is not `GREEN` (including `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`); `--baseline` when any entry is `SETUP_FAILED`; `--resolve-only` when any entry fails resolution.
- **`2`**: Usage error, invalid manifest (including `kind="LINK"` paired with `runner="missing"`), unknown guarantee, missing opt-in, missing required database/pooler URL, invalid `PERENNIAL_TEST_DATABASE_PREFIX`, or server disposability refusal.

## The Evidence of the Guarantees Page

A person writes the claims in `spec/model/guarantees.toml`. `faults/evidence_page` writes the results into the marked blocks of `website/src/content/docs/concepts/guarantees.md`.

1. `faults/evidence_page collect <report.json>...` joins the reports of one commit into `faults/evidence/results.json`. It reads the reports of `faults/run` and of the fault jobs of `group-verify`. It refuses reports of different commits.
2. `faults/evidence_page write` writes the page. `--out FILE` writes to another file, and `--check` only compares.

A claimed proof must be `GREEN`. An `AMBER` row passes only when its entry has `amber_allowed`, and the page shows it as `AMBER`. A fault row must have passed in the profile `default-bounds`. When one claimed proof did not pass, the program writes nothing and names each one.

In a tree without git, give `faults/run` the commit with `--commit`. Each report records the git blob id of every file of `core`, `clients`, `faults`, `spec`, `webui` and `.cargo`, and of the Cargo files of the root. `collect` compares them with the commit and refuses a run of another source, with the names of the files. It allows files that git ignores, such as build outputs. It does not check from which source an installed wheel or addon was built. A fault job of `group-verify` records no files, because CI checks out the commit.
