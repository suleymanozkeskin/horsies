# Horsies Fault Harness

Reproducible black-box fault-injection suite for Horsies durability and recovery verification.

## Scope

The Tier 1 Compose stack (`faults/tier1/compose.yaml`) runs one PostgreSQL instance, Toxiproxy
(`worker-pg`, `worker-session-pg`, `producer-pg`, and `web-pg`), and isolated worker containers
(`init: true`) on a private Docker Compose network with **zero host port bindings** and **no
privileged network operations** (blackholes use Toxiproxy `timeout=0`, not `iptables`).

The Tier 2 multi-node Compose stack (`faults/tier2/compose.yaml`) runs a synchronous PostgreSQL 16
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
| L1-lock | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` at `ISOLATED` finalize held past derived `EndWriteSpan` `min(RB, F)` + named `25s` margin (`50s` fast / `120s` default-bounds) — proves blocked end-write statement (`horsies_complete_tasks_fused`), public `AttemptRecorded(AttemptRecordEndWriteSpanEnded(last_send='ROW_UNCHANGED'))` inside lock window, `horsies_finalize_span_ended_total=+1`, bounded `held_ends 1->0`, head+tail `/livez` worker survival (`0` restarts, follow-up task completion), and `FAILED (WORKER_CRASHED)` with 1 attempt only (no second attempt; child-exit/overlap check not exercised) attributed via `horsies_recovery_tasks_total` after unlock | Python | Yes (`default-bounds`) |
| L2 | Worker `SIGKILL` during finalize commit (verified live row pre-kill, exit `137`) | Python | No |
| L3 | Downstream `reset_peer` during 20-task claim burst (`unstarted-is-not-a-crash/lost-claim-reply`) | Python | No |
| L3-start | Downstream `reset_peer` (`toxicity=0.5`) hitting `horsies_start_attempt` reply after commit (`unstarted-is-not-a-crash/lost-start-reply`); proven via `horsies_finalize_unstarted_released_total{from="running"} >= 1` and `claim_count >= 2` | Python | No |
| L4 | PostgreSQL container restart mid-flight across 8 diamond workflows | Python | No |
| L5-after-beats-{isolated-retryable,isolated-default,shared-async,shared-thread} | `SIGSTOP` worker parent PID only (`init: true` + Exec API) after `>= 3` runner beat passes in `horsies_heartbeats` (`ISOLATED` retryable & default policy, `SHARED_ASYNC`, `SHARED_THREAD`): emits 4 independent mode-suffixed rows proving every child self-terminates with exact exit code `83` (`RUN_LEASE_ENDED_EXIT_CODE`) inside derived `[lower, upper]` lease bounds strictly before attempt 2 starts on PostgreSQL's clock, zero overlap, exact post-`SIGCONT` exit `79`, and immutable attempt-1 history | Python | Yes (`default-bounds`) |
| L5-before-first-beat-{isolated-retryable,isolated-default,shared-async,shared-thread} | `SIGSTOP` worker parent PID only before the first runner beat pass (`0` runner heartbeats in `horsies_heartbeats`; 1 s after run frames on `default-bounds`, immediate on `fast`) across `ISOLATED` (retryable & default policy), `SHARED_ASYNC`, and `SHARED_THREAD`: emits 4 independent mode-suffixed rows proving run-frame initial run leases terminate every child with exit code `83` inside derived `[lower, upper]` bounds strictly before attempt 2 starts with zero overlap | Python | Yes (`default-bounds`) |
| L6-isolated | Linux cgroup v2 OOM kill (`worker-oom`: `mem_limit=1024m`, `swap=0`, `memory.oom.group=0`, sole-worker gate, `35s` watchdog, total row bound) of a rogue `ISOLATED` child beside 3 healthy siblings (`crash-at-most-once/oom` and `child-containment/oom`) | Python | Yes (`default-bounds`) |
| L6-shared-async | Linux cgroup v2 OOM kill (`worker-oom`: `mem_limit=1024m`, `swap=0`, `memory.oom.group=0`, sole-worker gate, `35s` watchdog, total row bound) of a rogue `SHARED_ASYNC` child sharing 4 seats (`crash-at-most-once/oom` and `child-containment/oom`) | Python | Yes (`default-bounds`) |
| L7 | Network blackhole (Toxiproxy `timeout=0` on worker + session proxies) and frozen PostgreSQL server (`docker pause postgres`) | Python | Yes (`default-bounds`) |
| L9 | Downstream `reset_peer` on producer `send()` (9A keyed+resend, 9B unkeyed+resend, 9C negative control) | Python | No |
| L10 | Poison task (`os._exit(1)`) with `max_retries=20` | Python | No |
| L14 | Workers and producers of release line `M` under load; `horsies upgrade` of line `M + 1` with an `Exclusive` migration (build variant `next-line-exclusive-migration`) (`schema-version-gate/mixed-builds`): every claim of an older worker (attempt `claimed_at`, claiming `worker_id`) within `P_probe + 1 s` of the request; older workers drain and exit `82` with their liveness rows deleted; older sends apply in the drain and are refused `RELEASE_LINE_SUPERSEDED` from `MIGRATING` on with no task left; `MIGRATING` after a sample with every older lock free and a sample with no older worker backend, and no older lock seen at or after it; `SETTLED`; a worker of `M + 1` completes every task once. No `42883` in a worker log: not exercised (the advance changes no function signature) | Python | No |
| L15-{python,rust,ts}-{cold,refuse,pause} | Observe-only mounted monitoring web UI (`/monitoring`) and standalone `horsies metrics` fleet collector under cold-boot `db.refuse`, warm `db.refuse` (`web-pg` disabled + 0 backends), and warm `db.pause` (`docker pause postgres` + unresponsive `SELECT 1` probe) — proves HTTP 503 within lower/upper bounds, `schema_state != ABSENT` (`UNKNOWN` when cold, retained `MATCH` when warm), zero DDL via PostgreSQL `ddl_command_start` event trigger, per-query fleet error counter growth, and zero-restart recovery | Python, Rust, TypeScript | No |
| L16 | `pg_terminate_backend` on verified `LISTEN` backend with bounded cancel delivery + 16B no-cancel control with `worker-session-pg` disabled (listener dropped, main-path beats land, running task not cancelled) + 16B session-cut cancel recovery: cancel issued with listener down and 0 session backends, no delivery before restore, then `worker-session-pg` restored and stop-poll cancel delivery within one beat interval | Python | No |
| L17 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` held past fail-closed window | Python | Yes |
| L18-immediate | Shorter-threshold peer (`worker-l18-peer`, `running_stale=40s/120s`) recovers a non-retryable `ISOLATED` task without grace from longer-threshold owner (`worker-l18-owner`, `running_stale=120s/300s`, `W=60s/150s`) while `LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE` blocks owner beats (`no-overlapping-attempts/peer-threshold`) — proves peer recovery via `horsies_recovery_tasks_total{action="running_failed"} >= 1`, peer survival, owner survival (zero restarts, head+tail `/livez`, post-unlock `/livez` + `/readyz`, follow-up task), `KillAtOnce` child death within derived `D + poll + slack` (`<= 22.1s/80.1s` after unlock), and immutable attempt-1 history (`FAILED / WORKER_CRASHED`, 1 attempt only) | Python | Yes (`default-bounds`) |
| L18-grace | Shorter-threshold peer (`worker-l18-peer`, `running_stale=40s/120s`) recovers a retryable `ISOLATED` task (`cancel_grace_ms=2000`, child ignores cancel) from longer-threshold owner (`worker-l18-owner`, `running_stale=120s/300s`, `W=60s/150s`) while `LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE` blocks owner beats (`no-overlapping-attempts/peer-threshold`) — proves peer recovery via `horsies_recovery_tasks_total{action="running_retried"} >= 1`, zero owner over-claim of attempt 2 across continuous lock-window `TaskDetail` + `TaskSummary` sampling, distinct-host peer attempt-2 execution, `CancelCause.CLAIM_LOST` delivery + 2s grace (`[1.75s, 3.0s]`), bounded overlap (`first_gone - attempt2_started_at <= D + cancel_grace`, `21.0s/79.0s`), owner & peer survival, and attempt 1 wrote nothing | Python | Yes (`default-bounds`) |
| L20 | `SIGTERM` 1s into a short `db.refuse` outage (fast 3s / default-bounds 15s) with 4 `ISOLATED` held ends (`task-end-survives-outage/sigterm-in-outage`) — proves worker enters stopping state without early exit, keeps held ends through outage, commits every result once with exact match, and exits `0` within derived `worker_stop_bound` | Python | Yes (`default-bounds`) |
| L21 | `db.refuse` longer than derived `regain_bound` with only `ISOLATED` held ends (`task-end-survives-outage/past-regain-bound`) — strictly requires exit `79` within `RB` and peer `OWNER_GONE` recovery (`TaskError.data['liveness_lock_free_since']`) strictly after exit `79`, never before | Python | Yes (`default-bounds`) |
| L22 | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` and `docker pause postgres` shorter than declared tolerance (`O < fault < T < RB`; calibrated at `default-bounds` 45s vs `O=35s`, `T=60s`, `RB=95s`; `fast` runs 6s and reports `INCONCLUSIVE` when passing because `T=8s <= O=17s`) (`worker-fails-closed/below-tolerance`) — proves no fail-closed stop, blocked runner beats cancel within `[I - 0.25s, I + E]` with `cancel_to_reply = max(0, (gone_epoch - query_start_epoch) - I)` (includes 50ms poll lag), zero beats during fault, and resumption after lock/pause ends | Python | Yes (`default-bounds`) |
| L23 | Open reader holding `AccessShareLock` on `horsies_key_reservations` while `CoreHandle.upgrade` (the code of `horsies upgrade`) applies embedded `Online` migration `1014` on a fresh database whose chain is installed through the version before `1014` (`worker-fails-closed/ddl-behind-reader`) — proves `55P03` lock-timeout give-up, exact 5 wait episodes with per-episode PG-clock bounds (the lock wait is the caller work bound), the refusal `LOCK_WAIT_EXHAUSTED` (report names migration `1014` and `55P03`) with `horsies_migrations` unchanged, and automatic retry of the same upgrade that settles after the reader ends; the live-worker lock wait, the `OutageTolerance.none()` `1ms` floor, a worker running throughout and a queued keyed send are not exercised (see "L23 upgrade path"); runner beats and worker fail-closed are not exercised | Python | Yes (`default-bounds`) |
| L24-no-loss | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion (`pg_promote(true, 30)`) strictly inside `[0, D)` of independent per-kind sync commits (plain send, keyed send, task end, workflow advance) under profile-derived `pg-repl` latency toxic `D = min(2500ms, end_write_deadline - 350ms)` (`650ms` on `fast`, `2.5s` on `default-bounds`) + paired async control (`synchronous_standby_names=''` losing `4/4`) (`faults/tier2/compose.yaml`; `sync-replication-no-loss/short-failover`) — proves pre-kill `sync_state='sync'` with exact `FIRST 1 (pg_standby)` and flushed LSN, every sync ack waiting `>= 0.8 * D` (vs `< 0.48 * D` and lost under async), timeline advance `>= 2` via `pg_walfile_name(pg_current_wal_lsn())`, zero lost sync commits, held ends stored once after restore on the promoted standby, and in-flight diamond phase-2 completing once per node | Python | Yes (`default-bounds`) |
| L24-deadline-below-rtt | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion under `pg-repl` latency toxic `D_above = end_write_deadline + 2500ms` (`3.5s` on `fast`, `32.5s` on `default-bounds`) strictly above the profile's end-write deadline (`faults/tier2/compose.yaml`; `sync-replication-no-loss/short-failover`) — observes `horsies_complete_tasks_fused` entering `SyncRepWaitForLSN`, lets `WorkDeadline` cancel + replay run (`horsies_finalize_retries_total{stage="phase1_persist"} >= 1`), `SIGKILL`s primary before `D_above` elapses, proves the worker never emits `AttemptRecordCompleted` for an un-replicated end, keeps `horsies_finalize_held_ends >= 1` pre-kill, and flushes the held end once with exact result after standby promotion with `0` worker restarts | Python | Yes (`default-bounds`) |
| L24-regain | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with derived worker outage in `(O + margin, T)` (`faults/tier2/compose.yaml`; `liveness-after-failover/regain`) — proves both `worker` and `reaper` survive (`0` restarts) and regain liveness locks at strictly greater generations within derived `RB` on `default-bounds` (`O=35s`, `T=60s`); `fast` (`T=8s <= O=17s`) reports `INCONCLUSIVE` when healthy | Python | Yes (`default-bounds`) |
| L24-owner-gone | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with `reaper` repointed first while `worker` remains cut past `check_interval + margin` inside `(O + margin, T)` (`faults/tier2/compose.yaml`; `owner-gone-rule/failover`) — proves `public.horsies_unheld_worker_owners` call delta `>= 1` on the promoted standby (from a verified zero baseline with zero prior worker/reaper clients; note: `-c track_functions=pl` is enabled on both PostgreSQL containers in `faults/tier2/compose.yaml`), zero `OWNER_GONE` recovery, and `worker` liveness regain with a newer generation on `default-bounds`; `fast` reports `INCONCLUSIVE` when healthy because `T <= O` | Python | Yes (`default-bounds`) |
| L25-no-loss | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion strictly inside `[0, D)` of independent per-kind sync commits (plain send, keyed send, task end, workflow advance) under profile-derived `pg-repl` latency toxic `D = min(2500ms, end_write_deadline - 350ms)` + paired async control (`synchronous_standby_names=''` losing `4/4`) across a worker partition `>= exit_upper_bound_s` (`faults/tier2/compose.yaml`; `sync-replication-no-loss/long-failover`) — proves zero lost sync commits (including pre-failover workflow/tasks) and held-end tasks accounted for with 1 attempt each | Python | Yes (`default-bounds`) |
| L25-past-bound | Synchronous-replication primary `SIGKILL` (fenced) + standby promotion with `worker` holding only ended bodies partitioned `>= exit_upper_bound_s` (`faults/tier2/compose.yaml`; `liveness-after-failover/past-bound`) — proves `worker` fails closed with exit `79` in derived `[exit_lower, exit_upper]` (`0` restarts) while old primary remains fenced, and the repointed `reaper` container recovers held-end tasks as `FAILED/WORKER_CRASHED` via `OWNER_GONE` (`1` attempt, recorded by recovery, zero `BEAT_AGE`) strictly after worker exit `79` and after `pg_promoted_epoch + owner_gone_span` on PostgreSQL's single clock | Python | Yes (`default-bounds`) |
| L29 | Workers of the build under test under load; a build of the same line with one `Online` migration (`same-line-online-migration`, a nullable column) starts and applies it beside them (`schema-version-gate/release-line`): no worker stops, no start refused, no fail-closed stop, each older worker starts a task after the migration commit (first read of its bookkeeping row; claiming `worker_id`), every task completes once | Python | No |
| L29-older-build-starts-after-migration | The run of `L29`, after the migration: a fresh worker, a fresh producer and `horsies upgrade` of the build under test start (`schema-version-gate/release-line`): the worker takes its lock, `install_schema_async` is admitted, `horsies upgrade` ends `ALREADY_SETTLED`, six sends complete once on the fresh worker, the chain and the line stay unchanged | Python | No |
| L30 | As `L14` with a build of `M + 1` whose chain equals `M`'s (`next-line`): a contract change with no SQL migration; no install lock hold (no migration is pending) | Python | No |
| L31 | Workers of horsies `0.8.2` (hash-pinned venv) live: `horsies upgrade` of the build under test returns `WORKERS_WITHOUT_RELEASE_LINE` naming them in its report line and migrates nothing; a worker of the build under test is refused with exit `1` and `Worker start failed (RELEASE_LINE_NOT_YET_ADVANCED)` within the start-to-lock time of a worker of the same build (a control database of the row) plus one connect and one statement; the `0.8.2` fleet keeps working. Shared invariants run: 1 (direct rows of the `0.8.2` probe tasks) and 5 only | Python | No |
| L32-killed-during-wait | `kill -9` of `horsies upgrade` in its drain wait (`next-line`): older workers restarted with backoff are refused with `82` inside the abandonment grace (`600 s` with no holder, from the recorded `holder_free_seen_at`), and the first restart after it withdraws the request and claims; no migration ran | Python | No |
| L32-killed-after-migrating | `kill -9` of `horsies upgrade` after `MIGRATING` (`next-line-exclusive-migration`): an older worker is refused with `82`; a rerun runs the chain and returns `SETTLED`. A partly applied chain: not exercised (no advance migration commits before the kill) | Python | No |
| L33-owner-gone-wait | `pg_terminate_backend` of an older worker's lock session in its drain (its liveness row `draining`) for an advance to `next-line-exclusive-migration` (`owner-gone-rule/drain-session-loss`): no lock taken again; `MIGRATING` no earlier than the recorded owner-gone span after the kill and no later than the span plus `2 P_probe + P`; `SETTLED`; the held task ends `WORKER_CRASHED` once | Python | No |
| L33-exit-79 | The run of `L33-owner-gone-wait`: exit `79` within the regain bound after the kill. `fast` reports `INCONCLUSIVE` when it ends `82`: its drain timeout ends the drain before the regain bound | Python | `default-bounds` |
| L34 | A worker of `M + 1` (`next-line`) on a database settled at `M`: refused with exit `1` and `Worker start failed (RELEASE_LINE_NOT_YET_ADVANCED)` within the start-to-lock time of the older worker of the row plus one connect and one statement; no request written; the older worker keeps working | Python | No |
| L35-{drain-read-committed,drain-open-across-migrating,migrating-read-committed,migrating-repeatable-read} | `send_in` of older-line producers across `horsies upgrade` (`next-line-exclusive-migration`) (`send-in/advance`): applied in the drain; a drain transaction kept open makes the `MIGRATING` write wait for its commit (the command seen waiting on `horsies_release_line`; while it is open the row reads only `pg_locks` and `pg_stat_activity`, because a read of `horsies_release_line` would queue behind that waiting write), and its task completes once; after `MIGRATING` refused as advanced by the write fence (`FenceAnswered`), nothing written and the caller transaction commits, also in repeatable read with a snapshot taken in the drain. No row of the old format after the settle: not exercised (the advance migration converts no rows) | Python | No |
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
| L47-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Upstream `reset_peer` on `COMMIT` after `send_in` before the server receives `COMMIT`, one row per driver across Python (`psycopg`, SQLAlchemy), Rust (`sqlx`, `tokio-postgres`), and TypeScript (`pg`, `postgres.js`; `send-in/conn-lost-before-commit`) — while the transaction is open, `pg_stat_activity` shows one backend of it, `idle in transaction`, from the Toxiproxy address; isolates the connection error to `COMMIT` (a committed order row after it is INCONCLUSIVE: the reset did not cut before `COMMIT`), proves atomic rollback (`0` `fault_send_in_orders` rows, `CommandNotRecorded`, `0` tasks), and verifies idempotent retry + replay (a lost connection in the replay is INCONCLUSIVE) | Python, Rust, TypeScript | No |
| L48-send-in-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Downstream `reset_peer` on `COMMIT` after `send_in` plus paired per-driver upstream-reset uncommitted control across Python, Rust, and TypeScript (`send-in/lost-commit-reply`) — proves one backend of the transaction, `idle in transaction`, from the Toxiproxy address while it is open, isolates the connection error to `COMMIT`, verifies backend exit before retry, proves `parse_command_id` + `command_result` recovers `CommandApplied(TaskEnqueued)` (toxic firing on the `COMMIT` reply is inferred indirectly from active toxic read-back + `COMMIT` connection error + committed pre-retry order row), proves keyed retry replays `TaskKeyReplayed` with one task per key, and confirms uncommitted control returns `CommandNotRecorded` (an operational error of the control never hides a RED of the main steps) | Python, Rust, TypeScript | No |
| L48-rerun-in-{python-{psycopg,sqlalchemy},rust-{sqlx,tokio-postgres},ts-{pg,postgres-js}} | Downstream `reset_peer` on `COMMIT` after `rerun_task_in` on a seeded failed source task (`retain_rerun_input_default=True`) plus paired per-driver upstream-reset uncommitted control across Python, Rust, and TypeScript (`rerun-in-caller-tx/lost-commit-reply`) — proves one backend of the transaction, `idle in transaction`, from the Toxiproxy address while it is open, isolates the connection error to `COMMIT`, verifies backend exit before retry, proves `parse_rerun_command_id` + `command_result` recovers `CommandApplied(RerunEnqueued)`, proves keyed retry replays `RerunKeyReplayed` (2 tasks total: source + rerun) and rerun executes to `COMPLETED`, and confirms uncommitted control returns `CommandNotRecorded` (an operational error of the control never hides a RED of the main steps) | Python, Rust, TypeScript | No |

| B1 | Synchronous streaming standby stopped, then cut by the `pg-repl` proxy, held under steady sends, claims, task ends and durable workflow steps on live workers (`default-bounds` and `fast` profiles, measured on `fast`): every tracked worker end-write and producer `SyncRep` waiter cancels within `[stated deadline - tolerance, deadline + E]` on the server clock (worker end-write deadline from the profile, producer call deadline 1 s), tasks/sends return typed outcomes or `MaybeSent`/`MaybeStarted` after the standby returns, staged task ends and durable workflow advances complete once after each return, live workers stay up with 0 restarts, and a final fenced failover to the promoted standby keeps every acknowledged task and workflow with its exact result, passes the shared invariants and the history check (session-pool writes with the 30 s caller bound may commit after the standby returns inside the hold) |
| B6 | `libfaketime` steps PostgreSQL across UTC leaf boundaries, close skew and retention drop horizons with daily and two-day retention classes: interval schedules fire across the boundary with unique deterministic fire IDs and no lost or doubled slot; a due fire whose daily leaf range is held closed defers then fires once after coverage opens the range; a range holding an open graph run and its open child is not closed or dropped while a closed class range closes and drops with its rows gone after its period; the held run completes once with workers alive |

## Release-Line Rows and Build Variants

The release-line rows (`L14`, `L29`-`L35`) need builds of two release lines in one run. A build
variant of `core/src/fault_harness_build.rs` needs two compile-time inputs: the flag
`--cfg horsies_fault_harness` in `RUSTFLAGS`, and the environment variable
`HORSIES_FAULT_HARNESS_BUILD`, which names the variant:

| Variant | Release line | Migration chain |
| --- | --- | --- |
| unset (every published build) | the committed `core/contract/release_line` | the embedded chain |
| `next-line` | committed + 1 | unchanged |
| `next-line-exclusive-migration` | committed + 1 | one `Exclusive` migration appended (a CHECK on `horsies_tasks` read under ACCESS EXCLUSIVE) |
| `same-line-online-migration` | committed | one `Online` migration appended (`ALTER TABLE horsies_tasks ADD COLUMN horsies_fault_harness_note text`: a nullable column with no default, which the contract check classes as no contract change; a `tools/contract-check` test pins it) |

The variable without the flag fails to compile, and so does a build without debug assertions
that carries a variant; `release.yml` and `typescript-packages.yml` fail when the variable is set.
So no published artifact (PyPI wheel, npm addon, binary) carries a variant, and a crate built from
the crates.io source with only the variable set does not compile. The suite builds the variant dev
wheels (with the flag) into `dist/release-line/<variant>/`; the image installs each in
`/opt/release-line/<variant>` under a freeze of `/opt/venv` as constraints, and horsies `0.8.2` in
`/opt/release-line/v0-8-2` from `tier1/horsies-0.8.2-requirements.txt` (hashes pinned). A missing
venv makes its rows `NOT_EXERCISED`; a session probe installs each build on an empty database and
checks its line, chain and the variant's object before a row uses it (`SETUP_FAILED` on a
mismatch).

Each release-line row runs on a database of its own (`fault_rl_<row>_<run>`, dropped at the end),
with workers, `horsies upgrade` and a verifier as child processes of the runner container, each
with the venv of its build. After an advance the verifier runs with the build of the new line,
because the database refuses the older line. To read the `MIGRATING` stage on the PostgreSQL
clock, a row holds the install lock (the session advisory lock of every installer,
`horsies:schema:v1`) from the first read of the request until it reads `MIGRATING`. When the
advance has a migration to apply, step 5 of `horsies upgrade` waits for it within
`INSTALL_LOCK_WAIT` (300 s). An installer that waits polls `pg_try_advisory_lock` every 25 ms
(`INSTALL_LOCK_POLL`) and never queues in `pg_locks`, so every poll during the hold reads, before the
stored line, the backends whose last statement is that try and started within 20 poll intervals:
the only one may be a session of the command, and only while the line is `MIGRATING`; anything
else makes the row `INCONCLUSIVE` and names the session. An advance with no
migration (`L30`) settles without the lock, so `L30` holds nothing: its drain ends no earlier than
the last read that still found the request, and a send after the first read of the new settled
line is after `MIGRATING`.

## Black-Box Rules

- Fault rows drive public APIs (`TaskHandle`, `WorkflowHandle`, `Horsies`, `horsies.monitoring`) and real processes.
- Fault-trigger proof and per-row verdict counting use public APIs and external observables only (`horsies.monitoring`, `TaskHandle` / `WorkflowHandle`, worker `--metrics-listen` `/livez` / `/readyz` / `/metrics`, `pg_stat_activity`, `pg_locks`, Toxiproxy proxy state, container exit codes, `/proc/<pid>/status`, the glibc `mallinfo2()` counters that the fault app samples in its own worker parent (`L49`), and external marker/fenced tables).
- No verdict reads internal log strings. Container logs (`DockerCtl.diagnostic_logs`) are captured strictly as diagnostic artifacts under `out/logs/` and startup error messages.
- No custom white-box decoders of internal binary/JSON columns: attempt history and task/workflow state are read via `horsies.monitoring`.
- **Single-host clock assumption:** Wall-clock comparisons between worker task markers (`ts_wall`) / PostgreSQL timestamps (`attempt.started_at`, `completed_at`, `failed_at`) and runner timestamps (`L1-refuse`, `L1-blackhole`, `L1-pause`, `L1-modes`, `L7`, `L16`, `L17`, `L38`), and the parent memory samples (`ts_wall`) against the window marks of the `L49` harness, assume all containers share one Docker host kernel clock (`CLOCK_REALTIME`).
- **L39 reaper-interval observability bound:** With `pool_size >= 2`, the reaper's advisory gate (`run_under_gate`) skips intervals as `GatedPass::Unavailable` when PostgreSQL refuses connections and does not increment `horsies_recovery_pass_failures_total`. L39 therefore proves elapsed reaper check intervals via wall-clock outage duration, zero worker DB backends, and live worker `/livez`, rather than a per-pass failure counter. In both `fast` (`30s > 25s`) and `default-bounds` (`900s > 95s`), L39's outage also exceeds `liveness_regain_bound_s`, and L39 requires zero fail-closed restarts after restore.

## Permitted Direct Database Reads

Every remaining direct SQL query in `faults/tier1/` and `faults/tier2/` is listed below with its reason; any unlisted internal table read is a defect:

| File | Function | Tables / Catalogs | Reason |
| --- | --- | --- | --- |
| `harness/db.py` | `wait_postgres`, `probe_postgres_liveness`, `install_ddl_guard`, `read_ddl_events`, `remove_ddl_guard`, `ensure_external_tables`, `truncate_all` | `horsies_*`, `fault_*`, `pg_event_trigger`, `SELECT 1` | Harness test-isolation setup, cleanup, closed-result paused-server protocol liveness probe (`L1-pause`, `L15-*-pause`), and `ddl_command_start` zero-DDL event trigger proof (`L15-*-{cold,refuse,pause}`) |
| `harness/db.py` | `fetch_external_write_summary`, `count_send_in_orders` | `fault_fenced_*`, `fault_unfenced_writes`, `fault_send_in_orders` | External harness side-effect tables (user-domain store under test, including transactional caller-DB orders in `L47-*` and `L48-*`) |
| `harness/db.py` | `list_app_backend_pids`, `wait_for_app_connection`, `wait_app_backends_gone`, `find_worker_listen_backends`, `wait_listen_backends_gone`, `terminate_backends`, `terminate_app_backends`, `terminate_app_backends_and_wait`, `list_advisory_lock_backend_pids`, `fetch_pg_clock_epoch`, `has_waiting_lock_on_table`, `list_table_lock_waiters`, `list_online_ddl_lock_waiters`, `open_online_ddl_access_share_lock`, `has_granted_table_lock`, `ensure_hog_backends_cleared`, `ConnectionExhaustionHog` | `pg_stat_activity`, `pg_locks`, `pg_settings`, `clock_timestamp()`, `SHOW max_connections`, `SHOW superuser_reserved_connections`, `LOCK TABLE ... IN ACCESS SHARE MODE`, `LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE` | PostgreSQL system catalogs, lock acquisition (zero row reads), and server clock used as external observables for backend readiness, dropped-connection/backend proof (`L36`, `L39`, `L39B`, `L44-socket`, `L47-*`, `L48-*`), `LISTEN` disconnect proof (`L16`), lock contention and beat cancel-to-reply / finalize span-end / peer-threshold lock / DDL wait-episode proofs (`L1-lock`, `L17`, `L18-immediate`, `L18-grace`, `L22`, `L23`), server-counted `max_connections` saturation and hog cleanup (`L40`), and server-keepalive advisory lock release and same-clock timestamps (`L44-net-cut`, `L44-silent-peer`) |
| `harness/db.py` | `fetch_migration_max_version`, `chain_version_before`, `embedded_chain_versions`, `list_live_worker_liveness_rows` | `horsies_migrations`, `horsies_worker_liveness`, `pg_locks` | Harness setup/cleanup, sole-worker pre-dispatch verification (`L6-*`, `L18-immediate`, `L18-grace`), and the version before migration `1014` for `L23` (`ddl-behind-reader`), read from the chain that the build embeds (`horsies._core`) |
| `harness/db.py` | `read_server_tcp_keepalives`, `configure_server_tcp_keepalives`, `reset_server_tcp_keepalives` | PostgreSQL server GUCs (`ALTER SYSTEM` / `SHOW tcp_*`) | Server-side TCP keepalive fault configuration and verification in `L44-net-cut` and `L44-silent-peer` (`server_keepalive_off` vs `server_keepalive_on`); `ALTER SYSTEM` modifies `postgresql.auto.conf` of the shared Compose PostgreSQL server and is reset and verified back to defaults in `finally` and between every row |
| `harness/db.py` | `fetch_runner_heartbeat_timestamps` | `horsies_heartbeats` | Per-task `role = 'runner'` heartbeat `sent_at` timestamps (PostgreSQL `NOW()` clock, 1-hour leaf retention floor) used in `L5-{after-beats,before-first-beat}-*`, `L18-immediate`, `L18-grace`, `L22`, and `L45` to prove initial/pre-lock runner beats, `>= 3` vs `0` runner beats before `SIGSTOP`, zero beats during below-tolerance faults, prompt beat resumption, and beat gap/lateness under container CPU starvation, and recorded as a labelled non-exercised control metric in `L23` (no public monitoring API exposes raw heartbeat series) |
| `harness/db.py` | `fetch_live_finalizing_at_set` | `horsies_tasks.finalizing_at` | Diagnostic metric in `L2` (public `TaskDetail` already drives the pre-commit `RUNNING` trigger check) |
| `harness/db.py` | `fetch_phase2_pending_count` | `horsies_run_phase2_pending` | Trigger observation in `L4` and diagnostic metric only in `L36` and `L38` (`L36` and `L38` verdicts use public `horsies.monitoring` node/task states and timestamps; no public API exposes the internal pending queue) |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-1) | `horsies_tasks`, `horsies_task_history` | Persisted task outcome uniqueness check (the database's own terminal record is the outcome users rely on) |
| `harness/invariants.py` | `check_all_invariants` / `check_client_db_invariants` (INV-3) | `fault_fenced_committed`, `fault_fenced_state` | External fenced-store double-write check |
| `harness/invariants.py` | `check_all_invariants` (INV-4) | `horsies_runs`, `horsies_graph_nodes`, `horsies_run_phase2_pending`, `horsies_run_recovery_failures` | Persisted graph run terminalization and pending/failure cleanup check (graph runs only; awaiting-build runs skipped) |
| `tier2/harness/replication.py` | `fetch_sync_replication_snapshot`, `wait_sync_standby_ready`, `wait_sync_standby_absent`, `wait_async_standby_ready`, `set_primary_synchronous_standby_names`, `fetch_node_role_and_timeline`, `promote_standby`, `fetch_worker_liveness_rows`, `fetch_schema_plpgsql_function_calls`, `fetch_app_backend_pids`, `has_non_heartbeat_sync_rep_waiters`, `has_sync_rep_waiter_matching`, `fetch_sync_rep_waiter_sample`, `fetch_sync_rep_waiter_sample_on_cursor` | `pg_stat_replication`, `pg_current_wal_flush_lsn()`, `pg_walfile_name(pg_current_wal_lsn())`, `pg_control_checkpoint()`, `pg_is_in_recovery()`, `pg_promote(true, 30)`, `pg_locks`, `horsies_worker_liveness`, `pg_stat_user_functions`, `pg_stat_activity`, `now()` | Multi-node synchronous vs asynchronous replication readiness, strict standby absence/return verification (`L27-*`), server-clock `SyncRep` waiter cancellation and cancel-to-reply timing (`L27-*`), standby promotion, WAL-file timeline advancement proof, advisory liveness lock generation verification, schema-qualified `public.horsies_unheld_worker_owners` read count, `SyncRep` commit wait/completion proof (`L24-deadline-below-rtt`, `L24-*`, `L25-*`, `L26`, `L27-*`), and leftover backend cleanup (`L24-*`, `L25-*`, `L26`, `L27-*`, `L28-*`) |
| `tier2/harness/wire_tap.py` | `fetch_pgbouncer_pool_stats` | PgBouncer admin console `SHOW POOLS` (database `pgbouncer`, not PostgreSQL) | `L49-*` diagnostics: waiting clients and the longest wait of the `horsies_faults` pool at the repoint and their peak in the flush window; the readiness check of `pgbouncer-l49` at setup. No verdict reads it: `maxwait < I` holds by configuration |
| `tier2/harness/pgbouncer.py` | `fetch_pgbouncer_admin_snapshot`, `wait_pgbouncer_ready` | PgBouncer admin console (`SHOW CONFIG`, `SHOW PEERS`) | Source-level verification of `pool_mode=transaction`, `peer_id`, and `[peers]` membership across peered and unpeered PgBouncer instances (`L28-peered`, `L28-unpeered`) |
| `tier2/tests/test_l28_pgbouncer_cancel.py` | `_acquire_tasks_exclusive_lock`, `_count_tasks_lock_waiters`, `_count_task_rows_by_id` | `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE`, `pg_locks` / `pg_stat_activity`, `SELECT count(*) FROM horsies_tasks WHERE id = %s` | Fault injection holding an exclusive lock on `horsies_tasks`, server-level proof that the blocked send enters and clears/persists in `pg_locks`, and zero-row-committed confirmation after lock release (`L28-peered`, `L28-unpeered`) |
| `harness/release_line.py` | `create_row_database`, `drop_row_database`, `row_database_exists` | `pg_database` (`CREATE DATABASE` / `DROP DATABASE ... WITH (FORCE)`) | Release-line rows: the database of one row run, created empty and dropped (and checked gone) in cleanup |
| `harness/release_line.py` | `read_line` | `horsies_release_line` | Release-line rows: the stored line, its stage and its PostgreSQL-clock times (`requested_at`, `migrating_at`, `settled_at`, `holder_free_seen_at`); the row is cleared at the settle, so polls record each stage as they see it |
| `harness/release_line.py` | `read_migration_versions`, `read_migration_installed_on`, `read_migration_presence`, `read_table_constraint_names`, `read_table_column_names` | `horsies_migrations`, `pg_constraint`, `pg_attribute` | Release-line rows: the chain a build installed (build identity probe, `L14` `L29` `L30` `L32` migrations), the start of `L29`'s `Online` migration (`installed_on`) and the first read that finds it (an upper bound of its commit), the variant's constraint or column |
| `harness/release_line.py` | `read_liveness`, `read_liveness_sample`, `advisory_lock_holder_pids`, `statement_tries`, `backend_pids`, `read_backends_with_prefixes`, `terminate_backend`, `table_lock_waiters`, `pg_clock_epoch` | `horsies_worker_liveness` (through `to_jsonb`, so a `0.8.2` schema reads), `pg_locks`, `pg_stat_activity`, `clock_timestamp()` | Release-line rows: which worker holds its liveness lock and its recorded line, regain bound and drain flag, between two clock reads (the last older lock seen held, the first sample with every older lock free); the backends of the older workers (`L14`, `L30`); the sessions that try the install lock during a hold (their last statement and its start); the lock session to terminate (`L33`); the sessions of a killed command (`L32`); the command waiting on `horsies_release_line` behind an open drain transaction (`L35`) |
| `harness/release_line.py` | `read_task_row_counts` | `horsies_tasks`, `horsies_task_history` | `L31` shared invariant 1 for the `0.8.2` probe tasks: this build does not read a database before the release line through its monitoring API |
| `tier2/harness/faketime.py` | `fetch_pg_clock_epoch`, `fetch_pg_postmaster_start_time`, `fetch_schedule_slot_rows` | `clock_timestamp()`, `pg_postmaster_start_time()`, `horsies_tasks`, `horsies_task_history`, `horsies_schedule_slot_task_id(...)` | Server-clock jump proof and single-clock kill-time brackets without PostgreSQL restart (`L19-claim-loss`, `L19-db-forward`, `L19-schedule-slot`), plus exact live + history scheduled-slot uniqueness and deterministic slot-ID audit for `L19-schedule-slot` |
| `tier2/tests/test_partition_lifetimes.py` | `_worker_row_alive`, `_read_ranges`, `_read_schedule_state`, `_schedule_fire_refusal_count`, `_open_child_task_count`, `_open_child_task_id`, `_wait_for_open_ranges`, `_retention_class_id`, `_run_retention_class`, `_hold_leaf_ddl_lock`, `_release_leaf_ddl_lock` | `horsies_workers`, `horsies_partition_ranges`, `horsies_retention_classes`, `horsies_schedule_state`, `horsies_schedule_names`, `horsies_schedule_fire_refusals`, `horsies_task_runs`, `horsies_task_run_ends`, `horsies_task_names`, `horsies_workflow_runs`, `pg_try_advisory_lock` | Partition boundary row: live worker registration, range states and close/drop records, schedule deferred state and slot grid audit, open child/run row presence, and the partition DDL advisory lock held to keep one daily leaf closed during the deferred-fire proof |
| `tier2/tests/test_sync_replication_under_load.py` | `_sample_loop_sync`, `_sample_waiters`, `_lsn_caught_up`, `_verify_history`, `_wait_held_ends_drained` | `pg_stat_activity`, `pg_locks`, `pg_class`, `now()`, `pg_current_wal_flush_lsn()`, `pg_last_wal_replay_lsn()`, `horsies_task_runs`, `horsies_task_run_ends`, `horsies_workflow_runs` | Synchronous standby under-load row: server-clock `SyncRep` waiter sampling by application name and end-write table lock, failover LSN caught-up check, acknowledged-run history check and end-path held-ends gauge |
| `tier2/tests/test_sync_replication_under_load.py` | `_sample_loop_sync`, `_sample_waiters`, `_lsn_caught_up`, `_verify_history`, `_wait_held_ends_drained` | `pg_stat_activity`, `now()`, `pg_current_wal_flush_lsn()`, `pg_last_wal_replay_lsn()`, `horsies_task_runs`, `horsies_task_run_ends`, `horsies_workflow_runs` | Synchronous standby under-load row: server-clock `SyncRep` waiter sampling by application name, failover LSN caught-up check, acknowledged-run history check and end-path held-ends gauge |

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
  - **Calibrated `default-bounds` `L1-lock` (`GREEN`):**
    `LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE` at `ISOLATED` finalize held for
    `120.17s >= 120s` (`95s` derived `EndWriteSpan` `min(RB, F)` + `25s` named margin,
    strictly below `150s` `fail_closed_window`): `horsies_complete_tasks_fused` blocked
    at `+10.114s` (`horsies_mark_finalizing` also observed blocked), `horsies_finalize_held_ends`
    peaked at `1` and returned to `0` in `95.007s` (`[93.5s, 109s]`, `447/447` scrapes ok),
    `horsies_finalize_span_ended_total` incremented by `+1`, public
    `AttemptRecorded(AttemptRecordEndWriteSpanEnded(last_send='ROW_UNCHANGED'))` fired inside
    the lock window at `record_duration_s=95.008s` (`fast`: `lock=50.206s >= 50s`,
    `held 1->0` `25.158s`, event `25.04s`), worker stayed alive across head (`113/113`,
    `pre=98`/`post=15`) and tail (`178/178`) `/livez` probes (`0` exits, `0` restarts,
    `/livez` + `/readyz` 200, completed a follow-up `fault_echo` task with `reaper` stopped),
    and recovery (`recorded_by=recovery`, attributed via `horsies_recovery_tasks_total{action="running_failed"}`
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
    kept `horsies_finalize_held_ends=4` at SIGTERM and before restore, committed `4/4` exact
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
  - **Calibrated `default-bounds` `L23` (`GREEN`):**
    exercises embedded `Online` migration `1014` (`horsies_key_reservations`) behind an
    `AccessShareLock` reader (`default-bounds` selects `min(60s, 30s) = 30s` caller work bound;
    `fast` selects `min(8s, 30s) = 8s` live-worker `T`; `retry` exercises `NoLiveWorker`
    `caller_work_bound=3s` and full chain restoration through migration `1020`; `NotRecorded`
    branch and `Exclusive` migrations touching `horsies_tasks` are not covered; runner beats
    on `horsies_heartbeats`/`horsies_tasks` and worker fail-closed are not exercised by this
    fault and recorded only as non-exercised control metrics). Proves exact `5`
    `AccessExclusiveLock` wait episodes with per-episode PG-clock bounds, queued keyed-send
    block & unblock, retryable `SCHEMA_INIT_FAILED` (`sqlstate=55P03`) with unchanged
    `horsies_migrations`, automatic retry to full migration restoration on reader end, and
    `T=0` (`OutageTolerance.none()` worker spawned inside the pinned Compose `runner`
    container) failing with `55P03` inside `[0.2s, 10s]` (above the 4-pause retry backoff
    floor and well below the 30s caller bound, proving the `1ms` floor rather than
    `lock_timeout=0`).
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
    run frames, `0` runner beats in `horsies_heartbeats`) sees all four children self-exit
    with code `83` at `148.479s–148.913s` inside `[145.615, 152.75]s`, DB-clock
    `gap_to_att2=159.439s–159.854s`, and exact `post_SIGCONT` exit `79` (`running=False`,
    `restarts=0`, `dt=0.26s`).
  - **Calibrated `default-bounds` `L6-isolated` and `L6-shared-async` (`GREEN`):**
    two independent rows on the dedicated `worker-oom` container (`mem_limit=1024m`, `swap=0`,
    `memory.oom.group=0`, baseline RSS `~309–336 MiB`, `35s` OOM watchdog, `20.25s` derived
    immediate crash bound, `265s` total row bound; pre-flight safety gate verifies Linux cgroup v2,
    hard memory cap, zero swap, `memory.oom.group=0`, and sole active worker in Docker and
    `horsies_worker_liveness`, returning `NOT_EXERCISED` if unmet):
    - `L6-isolated` (`6.62s` on `default-bounds`, `6.91s` on `fast`): kernel cgroup OOM
      (`oom_kill=+1`, `oom_group_kill=0`) kills the rogue `ISOLATED` child -> `FAILED
      (WORKER_CRASHED)` in `1.70s` (`fast`: `1.632s`, `<= 20.25s`, `1` attempt, `1`
      `started_at`, `1` harness start marker, `recorded_by=worker`,
      `horsies_worker_children_replaced_total{execution="ISOLATED"}=+1`), all `3/3` healthy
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
    (`core/src/worker/recovery/owner_gone.rs`), matching `timing.owner_gone_span_s` (`40s` on
    `fast`, `110s` on `default-bounds`). `L21` is `GREEN` on both profiles: on `fast`
    (`RB=25s`, `owner_gone_span=40s < running_stale=50s`), worker exits `79` at `20.88s` and
    both tasks recover as `OWNER_GONE` at `+20.85s/+20.87s` after exit (`40.70s/40.72s` after
    `liveness_lock_free_since`, `0/2` `BEAT_AGE`); on `default-bounds` (`RB=95s`,
    `owner_gone_span=110s`), worker exits `79` at `91.00s` and both tasks recover as
    `OWNER_GONE` at `+59.03s/+59.05s` after exit (`120.14s/120.16s` after
    `liveness_lock_free_since`, `0/2` `BEAT_AGE`). `L7` on `default-bounds` is `GREEN` with
    zero overlap (`blackhole`: `exit=79@91.99s`, `gap=63.433s`; `frozen_server`:
    `exit=79@91.88s`, `gap=155.986s`).
  - **Calibrated `default-bounds` `L18-immediate` and `L18-grace` (`GREEN`):**
    `worker-l18-owner` (`fault-reaper`, 2 `ISOLATED` seats, both occupied, `running_stale=300s`, `W=150s`)
    and `worker-l18-peer` (`fault-reaper`, 2 `ISOLATED` seats, 0 in use, `running_stale=120s`) under
    `LOCK TABLE horsies_heartbeats IN EXCLUSIVE MODE` held inside `(peer_stale=120s, owner_W - beat_to_lock_lag)`:
    - **Owner & peer survival:** `worker-l18-owner` never fails closed (`owner_running=True`, `0` restarts,
      head + tail + periodic `/livez` HTTP 200, post-unlock `/livez` + `/readyz` HTTP 200, follow-up
      `fault_echo` completed after peer stops); `worker-l18-peer` stays alive through the lock and proves
      recovery directly via `horsies_recovery_tasks_total{action="running_failed"} >= 1` and
      `horsies_recovery_tasks_total{action="running_retried"} >= 1`.
    - **`L18-immediate` (`KillAtOnce` on `ClaimLost(InHistory)`):** after unlock, owner kills the
      no-grace child within derived relative-to-unlock detection bound `D + poll + slack` (`22.1s` fast /
      `80.1s` default-bounds) without updating attempt-1 history (`FAILED / WORKER_CRASHED`, 1 attempt).
    - **`L18-grace` (`KillAfterGrace(2000ms)` on `ClaimLost(LiveAtOtherClaim)`):** continuous lock-window
      `TaskDetail` + `TaskSummary` polling proves peer claims and starts attempt 2 on a distinct host
      with zero owner over-claim while attempt 1's child is still running; after unlock, owner delivers
      `CancelCause.CLAIM_LOST`, waits the 2s grace (`[1.75s, 3.0s]`), and kills the ignoring child
      within both the relative-to-unlock bound (`D + cancel_grace + poll + slack`, `24.1s` fast / `82.1s`
      default-bounds) and the bounded-overlap ceiling (`first_gone - attempt2_started_at <= D + cancel_grace`,
      `21.0s` fast / `79.0s` default-bounds); attempt 1 writes nothing and attempt 2 commits once.

  - **Calibrated `fast` `B1` and `B6` (`GREEN`):**
    `B1` (`test_sync_replication_under_load.py`, `117.7 s`): synchronous standby stopped then cut by the `pg-repl` proxy, each held `12.5 s` under steady sends, task claims, task ends and durable workflow starts; tracked main-pool worker `SyncRep` end-write waiters had `12` and `12` bounded cancellations inside the `1 s` end-write deadline plus `E = 10 s` (max waiter wait `1.0422 s` and `1.0451 s` across both waiter kinds), producer waiters had `17` and `17` bounded cancellations, no over-deadline or early waiter, `56` sends and `27` workflow starts returned typed outcomes with no unexpected exception or over-allowance call, staged ends and durable advances completed once after each return, `0` worker restarts, and the final fenced failover preserved `36/36` acknowledged tasks and `13/13` acknowledged workflows with exact results, shared invariants and the history check clean. `B6` (`test_partition_lifetimes.py`, `115.62 s`): `libfaketime` stepped across 4 UTC leaf and retention boundaries; both schedules fired across the boundary with unique deterministic slots (`latest pre 5/post 2`, `catch-up pre 23/post 2`), the deferred fire in a held-closed daily range fired once after unlock, the closed two-day class range dropped with its rows gone, the open graph run and child range stayed open through its close and drop horizon, and the held run completed once with `0` worker restarts. Revert proofs on the same rows: restoring the hardcoded `30 s` end-write deadline made `B1` `RED` (`waiter_exceeded_stated_deadline`, `117.39 s`, worker waiters `2` over in the stop phase and `2` over in the cut phase with `0` bounded; max waiter wait `1.0871 s` and `1.0911 s`); restoring the range-close query without the live-work guard made `B6` `RED` (`range_closed_under_open_run`, `121.08 s`, `ranges_open=False`).

Both profiles use the same worker profiles: `fault-worker` runs 4 isolated
children, 1 shared async child of 64 seats and 1 shared thread child of 4 seats;
`fault-reaper` runs 2 isolated children, 1 shared async child of 4 seats and
1 shared thread child of 4 seats.

## Verdict Rubric

Defined authoritatively by the closed `Verdict` enum in `faults/tier1/harness/report.py` and applied consistently across all rows:

- **`GREEN`**: Fault trigger was proven (`fault_proof` non-empty), shared invariants passed (`0` violations), and the row's durability property held under its documented precondition (including when a negative control deliberately violates the precondition to verify why the safe API is required, as in L9 9C).
- **`AMBER`**: Fault trigger was proven (`fault_proof` non-empty) and shared invariants held (`0` violations), and the row's invariant holds only with a limit explicitly stated in the public docs at the cited `doc_limit_ref` (`path#heading-anchor`). An undocumented limit or open defect is **`RED`**, never `AMBER`.
- **`RED`**: Fault trigger was proven (`fault_proof` non-empty) and a durability invariant, shared invariant, or uncaught post-injection recovery/completion check failed, or an undocumented limit was observed.
- **`INCONCLUSIVE`**: The fault was injected, but external observables could not prove that it hit the required window or timing (e.g., L7 in `fast`, where `fail_closed_window - runner_heartbeat` is `24s <= 25s` derived `regain_bound`, so liveness exit-79 cannot be deterministically isolated from the runner-heartbeat watchdog). Never reported as `GREEN`.
- **`SETUP_FAILED`**: Harness setup failed *before* fault injection started (pytest setup phase, injection-tool error, or invariant-check DB failure). Post-injection product exceptions record `RED`.
- **`NOT_EXERCISED`**: No run reached the fault (row not built, skipped due to an unmet host requirement, or a row precondition/retry budget did not reach fault injection).

## L23 upgrade path

`L23` runs on the upgrade path. Each sub-case uses a fresh row database:

1. The chain is installed through the version before `1014`
   (`chain_version_before`, read from the chain that the build embeds, no literal version) with
   `CoreHandle.fault_harness_install_chain_through`.
2. A reader holds `AccessShareLock` on the target table of `1014`.
3. `CoreHandle.upgrade` (the code of `horsies upgrade`) runs to the final schema. The row reads
   the outcome name and the report text (`LOCK_WAIT_EXHAUSTED` or `SETTLED`).

A line advance drains the live workers before it runs migrations. The lock wait on this path is
the caller work bound (`pool_timeout_seconds`). The tolerance of a live worker does not apply.

Not covered by `L23` now:

- the lock wait `min(live worker tolerance, caller work bound)`;
- the `1ms` floor for `OutageTolerance.none()`;
- a worker that runs throughout the DDL;
- a keyed send queued behind the DDL.

These need an `Online` migration of the current line, applied by `install_schema_async` while a
worker of this build is live. They return with the first `Online` migration that follows the
last advance migration of the chain. The row then installs the chain through the
migration before it, starts a worker of this build, and applies the migration with
`install_schema_async` behind the reader. The core tests cover the live-worker branch of the lock
wait until then.

The returning row needs two helpers that were removed with the unused code. Restore them from
history (`git log -S`): `fetch_live_worker_outage_tolerances_ms` in `harness/db.py` (reads the
recorded `outage_tolerance_ms` of live workers) and the task `fault_l23_ddl_runner` in
`app/instance.py` (an `ISOLATED` control task that stays running during the lock waits). The row
also returns the `1ms` floor case for `OutageTolerance.none()`.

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
4. No graph node in `horsies_graph_nodes` stays non-terminal after its
   run is terminal; no `ACTIVE` graph run remains after all its nodes are
   terminal (after one reaper cycle); no unresolved rows stay in
   `horsies_run_phase2_pending` or `horsies_run_recovery_failures`. The check
   reads only runs of form `GRAPH` and skips runs with build stage
   `AWAITING_BUILD`.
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

The multi-node Tier 2 suite (`L24-no-loss`, `L24-deadline-below-rtt`, `L24-regain`,
`L24-owner-gone`, `L25-no-loss`, `L25-past-bound`, `L26`, `L19-claim-loss`, `L19-db-forward`,
`L19-schedule-slot`, `L27-task-end`, `L27-standby-lost`,
`L28-peered`, `L28-unpeered`, `L49-bytes-fill`, `L49-count-fill`, `L49-above-budget`,
`L49-past-span`) requires a Linux Docker host with access to the Docker socket and
runs on GitHub Actions via the unified `fault-plan` / `fault` matrix job in
`.github/workflows/group-verify.yml` whenever `fault_rows` selects `tier2`, `all`, or matching row
ids (e.g. `"L49-bytes-fill,L49-count-fill,L49-above-budget,L49-past-span"`; with `fault_profile` in `fast`, `default-bounds`, or `both`). Artifacts are written to
`faults/tier2/out/` (`report.json`, `report.md`, `logs/`). `L28-peered` and `L28-unpeered`
(`pooler-support/cancel`) run two digest-pinned PgBouncer v1.24.1 transaction-mode pairs
(`pgbouncer-peer-1/2` with `[peers]`, `pgbouncer-nopeer-1/2` without peering) behind
`PgBouncerCancelRouter` (routing queries to peer 1 and `CancelRequest` packets to peer 2), proving
warm-connection reuse, SQLSTATE `57014` (`CoreServerError`) with zero committed rows and connection
discard under peering vs `OutcomeUnknown` (`CoreConnectionError`) within `P + E` and connection
discard without peering. `L49` runs 4 worker containers × 16 busy `SHARED_ASYNC` seats
through `pgbouncer-l49` and `l49-wire-tap` (a wire-level observer of the batch caps and of the
oversized sends per worker), verifying byte-fill gate closure at 8 held ends, count-fill at 16 held
ends, the memory bounds of each worker parent, no end given up at its span end in the short outages, above-budget
single sends proven inside the outage, and a span cut of the main pool past the span that judges
each cut end by its own span. The span of a held end starts when the end reaches the worker (its
`AttemptEnded` event, which the fault app writes to `_events/l49_attempt_ended.jsonl`) and lasts
`held_span_s`. An end whose span ended before the repoint of `worker-pg` must emit
`EndWriteSpanEnded` and be recovered `WORKER_CRASHED`; an end whose span ends at least the return
allowance A after the repoint returned must be stored once by the worker; an end between them may
be either, or a `COMMIT_UNKNOWN` give-up whose last send committed. A
(`l49_past_span_return_allowance_s`) is the time until PgBouncer serves clients again,
`max(server_connect_timeout, server_login_retry) + END_SEND_LONGEST_WAIT + server_connect_timeout`
(a client request that finds no server fails at once, and starts a login at most every
`server_login_retry`), plus the span left that gives the next send the full I under the wait
`min(backoff, left / 2)`, `min(I + END_SEND_LONGEST_WAIT, 2 x I)`: 13 s on `fast`, 46 s on
`default-bounds`. Each worker's 8 cut ends are released in two waves (`derive_l49_past_span_layout`,
times after the cut start): 4 at the cut and 4 at `R + A + D`, with the read budget
`R = (min(held_span_s, B) - A - D) / 2`, the beat read bound
`B = fail_closed_window - I - min(BEAT_RETRY_MAX_DELAY, I) - server_connect_timeout` (a beat pass
that started before the last task finished can still write, and the write waits at most
`server_connect_timeout` for PgBouncer) and the repoint bound `D = L49_REPOINT_BOUND_S` (1 s; the
run is INCONCLUSIVE when the repoint of `worker-pg` takes longer); the cut lasts `held_span_s + R`.
On `fast`: R 3 s, wave two at 17 s, cut 28 s, B 20 s; on `default-bounds`: R 24 s, wave two at
71 s, cut 119 s, B 112 s. A cut end with no `AttemptEnded` event is INCONCLUSIVE
`span_starts_not_read`, and one not read by B is INCONCLUSIVE `post_fault_harness_error` (its
worker may fail closed). A cut with no span ended in it is INCONCLUSIVE `no_span_ended_in_cut`;
a cut with no span open after the return is INCONCLUSIVE `no_span_open_after_return`. Not exercised by `L49`: `RECONNECT_RAMP` (16
seats cannot reach the surge threshold of 64 waiting rows; the core test
`worker::finalize_batch::tests::no_surge_flusher_starts_in_the_reconnect_ramp` pins it) and "no
claim while the gate is closed" (no claim can succeed in the outage, and the gate opens with the
first batch after the repoint). PgBouncer `maxwait < I` holds by configuration: `default_pool_size`
44 equals the workers' most client connections (4 × (parent pool 8 + runner heartbeat pool 1 +
child pool 2)); `SHOW POOLS` is recorded as diagnostics. A sampler thread of the fault app in each
worker parent (`tier2/app/l49_parent_memory.py`; never in a horsies child) writes `VmRSS` of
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
`row:<claim>`, and in `L49-past-span` each failed cut end as `<task id>:<worker>:<place>:<outcome>`;
the wire audit counts the fused statements that the tap did not decode per cause
(`connection_ended`, `parameter_shape`). `report.json` records each held end that was not stored
once or that its worker gave up at the span end (`lost_held_ends`: task id, worker, final row
status, error code, attempts, `recorded_by`, and the `last_send` of its span-ended event), every
cut end of `L49-past-span` (`cut_ends`: its span start and end, place, span-ended event, row and
outcome) with the wall times of the cut (`cut_window`), and the
`logs` folder keeps the timestamped logs of the 4 workers, PgBouncer and the wire tap of each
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

### Entry Forms

| Runner | `id` | Notes |
| --- | --- | --- |
| `pytest` | `<repo-relative file>::<node id>` | A parametrized test matches by prefix. |
| `cargo` | `<crate> --exact <test path>` | `cargo_target` is `lib` or a test file name. A crate of the root workspace is selected with `-p`. A crate outside it (`clients/rust/tests/worker`, `clients/rust/tests/e2e`) names `cargo_manifest`, the repo-relative path of its `Cargo.toml`, and is selected with `--manifest-path`. |
| `ts-e2e`, `ts-unit` | `<repo-relative *.test.ts file>::<test title>` | The title is the string or template literal of the `test(` call. A template title may be written as in the source (its `${...}` holes match anything) or as its static text before the first hole (a test made once per mode). `--ts-runtime bun` runs `bun test`; `--ts-runtime node` runs `node --test` and reports `NOT_EXERCISED` for a file that imports `bun:test`. |

### Safety Rules

- Executing proofs requires explicit opt-in (`--i-understand-this-drops-databases` or `HORSIES_FAULTS_OPT_IN=1`).
- The disposable PostgreSQL server URL is read strictly from `HORSIES_TEST_DATABASE_URL`, and the transaction-mode pooler URL strictly from `HORSIES_TEST_DATABASE_URL_TRANSACTION`. Legacy or fallback variables (`DATABASE_URL`, `DB_PASSWORD`, `HORSES_E2E_DB_URL`, `.env`, `localhost`) are never used and are stripped from every child environment.
- `HORSIES_PGBOUNCER_TEST=1` and `HORSIES_TEST_DATABASE_URL_TRANSACTION` are passed ONLY to entries that declare `requires = ["pgbouncer"]` and are always stripped for all other entries so non-PgBouncer suites run in fresh per-session `horsies_test_*` databases.
- Before executing any proof that requires PostgreSQL, `faults/run` connects to `HORSIES_TEST_DATABASE_URL` and refuses (exit `2`, `NonDisposableServerError`) if the server holds any database other than `postgres`, `template0`, `template1`, and `<prefix>*` (default `horsies_test_`, configurable only via `HORSIES_TEST_DATABASE_PREFIX`).

### Exit-Code Policy

- **`0`**: Default mode when every selected entry finishes `GREEN`, `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`; `--baseline` when no entry is `SETUP_FAILED`; `--resolve-only` when all runnable entries resolve.
- **`1`**: Default mode when any entry is `RED` or `SETUP_FAILED`; `--assert-all-green` when any entry is not `GREEN` (including `AMBER`, `INCONCLUSIVE`, or `NOT_EXERCISED`); `--baseline` when any entry is `SETUP_FAILED`; `--resolve-only` when any entry fails resolution.
- **`2`**: Usage error, invalid manifest (including `kind="LINK"` paired with `runner="missing"`), unknown guarantee, missing opt-in, missing required database/pooler URL, invalid `HORSIES_TEST_DATABASE_PREFIX`, or server disposability refusal.
