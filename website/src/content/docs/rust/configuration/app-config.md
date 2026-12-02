---
title: App Config
summary: Build the app from an AppConfig, choose its schema mode, and register tasks, queues and state.
related: [../tasks/defining-tasks, ../../configuration/broker-config, ../../configuration/recovery-config, ../../configuration/retention-config]
tags: [rust, configuration, AppConfig, Horsies, SchemaMode]
---

# App Config

`Horsies` is the app of a Rust process: its configuration, its task registrations, its state, and the core handle that connects at the first operation. Every process of a deployment builds the same app in `main`.

## Build the App

```rust
use horsies::{AppConfig, KeyHorizon, OutageTolerance, Horsies, ValidationReport};

fn build_app() -> Result<Horsies, ValidationReport> {
    let config = AppConfig::from_database_url("postgresql://app:secret@db.example.com:5432/horsies", OutageTolerance::none(), KeyHorizon::from_days(1).expect("one day is a key horizon"));
    Horsies::new(config)
}
```

`Horsies::new` does no I/O. It validates the config, builds the core's producer manifest, and returns an app whose handle connects at the first operation (a send, a read). A config that does not validate is refused with a `ValidationReport` of the phase `config`: `refusals()` holds every refusal of the validation. `ValidationReport` converts into one `HorsiesError`, so `?` works in a function that returns `HorsiesError`.

## Schema Modes

| Constructor | Schema mode | The handle |
|-------------|-------------|------------|
| `Horsies::new(config)` | `SchemaMode::MigrateAndValidate` | Installs the schema at `install_schema()` or at the first operation, or checks it |
| `Horsies::with_schema_mode(config, SchemaMode::ObserveOnly)` | `ObserveOnly` | Runs no schema DDL. For monitoring tools |
| `Horsies::with_schema_mode(config, SchemaMode::AssumeInitialized)` | `AssumeInitialized` | Runs no schema DDL and uses no listener |
| `Horsies::with_core_connection(config, connection)` | the mode of `connection` | Uses an `Arc<CoreConnection>` that another app or the caller shares. The connection settings are those of `connection` |

See [Database Config](/horsies/configuration/broker-config/#schema-initialization) for the install.

### Install at Startup

`app.install_schema().await` (blocking form: `app.blocking().install_schema()`) runs the schema step of the app's handle now, the step that the first send runs otherwise. Call it once when the process starts, before the first send: a refusal then shows at start, and the first send in your transaction does not install the schema while your transaction is open.

```rust
use horsies::{DatabaseOperationError, Horsies, SchemaInstall};

async fn install_at_startup(app: &Horsies) -> Result<SchemaInstall, String> {
    app.install_schema().await.map_err(|error| {
        let advice = match &error {
            DatabaseOperationError::ReleaseLineNotYetAdvanced { .. } => {
                "run `upgrade` with this build"
            }
            DatabaseOperationError::ReleaseLineMigrationFailed { .. } => {
                "fix the failed migration, then run `upgrade` with a build of `to_line`"
            }
            DatabaseOperationError::ReleaseLineNewer { .. }
            | DatabaseOperationError::ReleaseLineSuperseded { .. } => {
                "run a build of the database's release line"
            }
            _ => "read the code and the cause",
        };
        format!("{advice}: {error}")
    })
}
```

| Answer | When | After it |
|--------|------|----------|
| `Ok(SchemaInstall::Installed { version })` | `MigrateAndValidate`: the stored release line admits this build; the pending migrations of this build are applied, the client family is recorded or checked, and the coverage pass ran. An empty database gets the whole chain and this build's release line | The database is at `version`, the schema version of this build |
| `Ok(SchemaInstall::NotRun)` | `ObserveOnly`, `AssumeInitialized`: the stored release line admits this build. No schema statement ran | Nothing was written |
| `Err(ReleaseLineNotYetAdvanced { stored, own_line, .. })` | The database does not admit this build's line yet: an older line, an advance to it that has not settled, or a schema from before the release line. In `ObserveOnly` and `AssumeInitialized`, also a database with no horsies schema. Retryable | Nothing was written. Run `upgrade` with this build |
| `Err(ReleaseLineNewer { stored, own_line, .. })` | The database is at a newer release line. Not retryable | Nothing was written. Run a build of the database's line |
| `Err(ReleaseLineSuperseded { own_line, to_line, .. })` | An advance away from this build's line runs. Not retryable | Nothing was written. Run a build of `to_line` |
| `Err(ReleaseLineMigrationFailed { from_line, to_line, own_line, version, sqlstate, failure, failed_at, .. })` | `upgrade` recorded an advance migration that the server refused with a permanent SQLSTATE. Not retryable | Nothing was written. Fix the cause that `version`, `sqlstate` and `failure` name, then run `upgrade` with a build of `to_line`. |
| `Err(OperationFailed { .. })` with `SCHEMA_INIT_FAILED` | Every other failure: the database cannot be reached, the fleet schema lock did not come within its wait, the schema or the client family is refused. The retry rule is the cause's | Migrations that committed before the failure stay committed |
| `Err(AsyncContext { .. })` | The blocking form on a thread that runs a tokio runtime | Nothing ran |

- The call never advances the release line. Only `upgrade` does.
- A success is kept for the app's handle: a later call runs nothing and gives the same answer. A failure is not kept: the next call, or the next send, runs the step again.
- In a worker child the call runs on the child's producer handle, as a send does.
- `app.ping_database()` is a probe: it connects the app's handle and runs one `SELECT 1`, with no schema statement.
- `ReleaseLineNewer`, `ReleaseLineSuperseded` and `ReleaseLineNotYetAdvanced` are the same on every call: a send, a workflow start, a send or a rerun in your transaction, and the install. `ReleaseLineMigrationFailed` is given by a send, a workflow start and the install; a send or a rerun in your transaction gives `ReleaseLineNotYetAdvanced` while a failed migration is recorded. The table is on [Error Types](/horsies/tasks/error-types/).

## AppConfig

`AppConfig` is the core's one config schema, which the Python client reads too. `AppConfig::from_database_url(url, database_outage_tolerance, idempotency_key_horizon)` builds it with every default but the outage tolerance and the key horizon, which have none. The meaning, the default and the range of each field are on the shared pages.

| Field | Type | Meaning |
|-------|------|---------|
| `queue_mode` | `QueueMode` (`Default`, `Custom`) | [Queue Modes](/horsies/concepts/queue-modes/) |
| `custom_queues` | `Option<Vec<CustomQueueConfig>>` (`name`, `priority`, `max_concurrency`) | [Queue Modes](/horsies/concepts/queue-modes/) |
| `database` | `PostgresConfig` | [Database Config](/horsies/configuration/broker-config/) |
| `database_outage_tolerance` | `OutageTolerance` (`OutageTolerance::none()` or `OutageTolerance::tolerate(duration, held_results_budget)?`), required | [Database Outage Tolerance](#database-outage-tolerance) |
| `idempotency_key_horizon` | `KeyHorizon` (`KeyHorizon::from_days(n)?` and the other `from_*` constructors), 1 µs to 1825 days, required. A `?` on a refused horizon in a function that returns `HorsiesError` gives `KEY_HORIZON_INVALID`. In JSON and TOML the key is `idempotency_key_horizon_micros`, a number of microseconds; a refused value names `KEY_HORIZON_INVALID` | [Send Options](/horsies/rust/tasks/sending-tasks/#send-options) |
| `cluster_wide_cap` | `ClusterCapSetting::ClusterCap { tasks }` or `ClusterCapSetting::NoClusterCap` (default) | [Concurrency](/horsies/workers/concurrency/) |
| `prefetch_buffer` | `u32` | [Concurrency](/horsies/workers/concurrency/) |
| `claim_lease_ms` | `Option<u32>` | [Concurrency](/horsies/workers/concurrency/) |
| `max_claim_renew_age_ms` | `u32` | [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/) |
| `payload` | `PayloadPolicy` | [Sending Tasks](/horsies/rust/tasks/sending-tasks/#payload-size) |
| `recovery` | `RecoveryConfig` | [Recovery Config](/horsies/configuration/recovery-config/) |
| `retention` | `RetentionConfig` | [Retention Config](/horsies/configuration/retention-config/) |
| `resilience` | `WorkerResilienceConfig` | [Worker Architecture](/horsies/workers/worker-architecture/) |
| `worker_profiles` | `BTreeMap<String, WorkerProfile>` | [Concurrency](/horsies/workers/concurrency/) |
| `schedule` | `Option<ScheduleConfig>` | [Scheduler Overview](/horsies/scheduling/scheduler-overview/) |
| `resend_on_transient_error` | `bool` | [Sending Tasks](/horsies/rust/tasks/sending-tasks/#resend-on-transient-errors) |
| `app_databases` | `AppDatabases` (`AppDatabases::new([("core", AppDatabase::same_as_horsies_database())])?`), default none. A name is 1 to 63 bytes of `[a-z][a-z0-9_]*`, at most 64 entries. In JSON and TOML: `{"core": {"kind": "SAME_AS_HORSIES_DATABASE"}}` | [Send in Your Transaction](/horsies/rust/operations/send-in-your-transaction/) |

```rust
use horsies::{AppConfig, KeyHorizon, OutageTolerance, CustomQueueConfig, Horsies, QueueMode, ValidationReport};

fn build_app(database_url: &str) -> Result<Horsies, ValidationReport> {
    let config = AppConfig {
        queue_mode: QueueMode::Custom,
        custom_queues: Some(vec![
            CustomQueueConfig { name: "critical".to_owned(), priority: 1, max_concurrency: None },
            CustomQueueConfig { name: "standard".to_owned(), priority: 50, max_concurrency: Some(10) },
        ]),
        ..AppConfig::from_database_url(database_url, OutageTolerance::none(), KeyHorizon::from_days(1).expect("one day is a key horizon"))
    };
    Horsies::new(config)
}
```

### PostgresConfig

`PostgresConfig::from_database_url(url)` builds the database config with every default. Four fields are enums, as the Python classes:

| Field | Type | Python classes |
|-------|------|----------------|
| `session_database` | `SessionDatabase::SameAsDatabaseUrl` (default) or `SessionDatabase::Separate { url }` | `SessionDatabaseSameAsDatabaseUrl`, `SessionDatabaseSeparate` |
| `pool_recycle` | `PoolRecycle::Never` or `PoolRecycle::AfterSeconds { seconds: WholeSeconds }` | `PoolRecycleNever`, `PoolRecycleAfterSeconds` |
| `tcp_keepalives` | `TcpKeepalivesConfig::Off` or `TcpKeepalivesConfig::On { idle_seconds, interval_seconds, probes }` | `TcpKeepalivesOff`, `TcpKeepalivesOn` |
| `tcp_user_timeout` | `TcpUserTimeoutConfig::SystemDefault` or `TcpUserTimeoutConfig::After { milliseconds }` | `TcpUserTimeoutSystemDefault`, `TcpUserTimeoutAfter` |

The keepalive and user timeout values are plain `u32` numbers. `Horsies::new` refuses a value outside its bound with `HRS-215` (`CONFIG_INVALID_KEEPALIVE`), and the message names the field, for example `tcp_keepalives.probes`. In a TOML file, a separate session database is `session_database = { kind = "SEPARATE", url = "postgresql://..." }`.

The other fields have the names and the meanings of the [Database Config](/horsies/configuration/broker-config/) table.

#### Pool Size

`pool_size` (default 5) and `max_overflow` (default 10) size the general broker pool: `pool_size` persistent connections, and up to `max_overflow` more under load. The Python client has the same defaults.

- The general broker serves producers, web processes, schedulers and app-level APIs.
- It does not size the pools of a worker. The worker process opens the `pool` of its worker profile, and task code in a worker child opens the `task_send_pool` of its child kind. See [Worker Setup](/horsies/rust/workers/worker-setup/#pools).

| Deployment | pool_size | max_overflow |
|------------|-----------|--------------|
| Development | 2-5 | 5 |
| Small production | 5-10 | 10-20 |
| High traffic | 10-20 | 20-40 |

Raise both values for a producer that sends at a high rate:

```rust
use horsies::{AppConfig, KeyHorizon, OutageTolerance, Horsies, PostgresConfig, ValidationReport};

fn build_high_traffic_app(database_url: &str) -> Result<Horsies, ValidationReport> {
    let config = AppConfig {
        database: PostgresConfig {
            pool_size: 20,
            max_overflow: 40,
            ..PostgresConfig::from_database_url(database_url)
        },
        ..AppConfig::from_database_url(database_url, OutageTolerance::none(), KeyHorizon::from_days(1).expect("one day is a key horizon"))
    };
    Horsies::new(config)
}
```

## Database Outage Tolerance

`database_outage_tolerance` is required and has no default. The right value is a choice of the workload.

```rust
use std::time::Duration;

use horsies::{AppConfig, ByteSize, KeyHorizon, OutageTolerance, OutageToleranceInvalid, WorkerProfile};

fn tolerant(url: &str) -> Result<AppConfig, OutageToleranceInvalid> {
    // The worker rides through an outage of up to 60 s and holds up to 256 MiB
    // of finished results.
    let tolerance =
        OutageTolerance::tolerate(Duration::from_secs(60), ByteSize::from_mebibytes(256))?;
    Ok(AppConfig::from_database_url(url, tolerance, KeyHorizon::from_days(1).expect("one day is a key horizon")))
}

fn strict(url: &str) -> AppConfig {
    // The worker holds no result through an outage.
    AppConfig::from_database_url(url, OutageTolerance::none(), KeyHorizon::from_days(1).expect("one day is a key horizon"))
}

fn small_budget() -> WorkerProfile {
    WorkerProfile {
        held_results_budget: Some(ByteSize::from_mebibytes(64)),
        ..WorkerProfile::default()
    }
}
```

| Value | Meaning |
|-------|---------|
| `OutageTolerance::none()` | The worker holds no result through an outage. No budget exists. `T` = 0 in every derivation below. |
| `OutageTolerance::tolerate(duration, held_results_budget)` | The worker rides through an outage of `duration` and holds finished results up to `held_results_budget`. Both values are required. |

- `duration`: whole milliseconds, from 1 ms to 3,600,000 ms. Use `none()` for no tolerance.
- `held_results_budget`: `ByteSize::from_bytes`, `from_kibibytes`, `from_mebibytes` or `from_gibibytes`, from 1 byte to 16 GiB. The bound refuses a value in the wrong unit.
- `tolerate` returns `Err(OutageToleranceInvalid)` for a value outside its bound: `DurationNotPositive`, `DurationNotWholeMilliseconds`, `DurationAboveMaximum`, `BudgetNotPositive` or `BudgetAboveMaximum`. A JSON or TOML config refuses the same values with the same code, `OUTAGE_TOLERANCE_INVALID` (`HRS-230`).
- `WorkerProfile::held_results_budget` replaces the budget for the workers of one profile. With `OutageTolerance::none()` the override is refused with `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` (`HRS-231`).

### Regain bound

Each worker holds a liveness lock on its session connection. The longest it runs a task without a confirmed hold of that lock is its regain bound `RB`.

| Term | Meaning |
|------|---------|
| `T` | The declared `duration`; 0 for `none()`. |
| `I` | `recovery.runner_heartbeat_interval_ms`. |
| `W` | The fail-closed window: half of `recovery.running_stale_threshold_ms`. |
| `E` | The worst end of a statement after its deadline: 10 s. |
| `R` | The heartbeat retry wait: the smaller of 5 s and `I`. |
| `O` | The regain overhead: 5 s probe interval + 2 x the connect bound of the session URL + 5 s reconnect wait + 5 s lock statement. The connect bound is `connect_timeout` (10 s by default) times the number of hosts. |
| `RB` | `T + O`. |

With `recovery.fail_stale_running` on, `RB` never exceeds `W`. A worker checks this when it starts:

- `W < O`: no duration is valid, `none()` included. The worker refuses to start with `WINDOW_BELOW_REGAIN_FLOOR` (`HRS-229`). The message gives the smallest `running_stale_threshold_ms`, which is `2 x O`.
- `T` above `min(max(0, W - I - E - R), W - O)`: the worker refuses to start with `OUTAGE_TOLERANCE_ABOVE_MAXIMUM` (`HRS-228`). The message gives the maximum.
- With `fail_stale_running` off, no reaper acts on `RB`: the duration is not capped. The budget still applies.

A peer judges a worker gone only after `RB` + 15 s. With the defaults (`I` = 30 s, `W` = 150 s) and one host in the session URL, `O` = 35 s and the largest `T` is 105 s; `T` = 60 s gives `RB` = 95 s. With two hosts, `O` = 55 s and the largest `T` is 95 s.

## Rules That Only a Rust App Has

`Horsies::new` refuses these configs:

| Config | Refusal |
|--------|---------|
| `database.pool_size` outside 1 to 10,000, or `database.max_overflow` above 10,000 | `HorsiesError` `HRS-213` (`ConfigInvalidDatabasePool`) "invalid database config: database.<field>: ...", one refusal for each value |
| A worker profile whose `preload` is `ChildPreload::Library` or `ChildPreload::App` | `HRS-218` (`ConfigInvalidWorkerProfile`) with the path `worker_profiles.<name>.preload`. A Rust worker starts each child with `exec` of its own binary, so there is nothing to preload. A profile that does not set `preload` (`..WorkerProfile::default()`, or a config file without the key) has `ChildPreload::NoPreload` |

## Queues

| Method | Returns |
|--------|---------|
| `get_valid_queue_names()` | `Vec<String>`: `default` in `Default` mode, the configured queues in `Custom` mode |
| `validate_queue(queue)` | `Result<(), HorsiesError>`: refuses with `HRS-103` (`TaskInvalidQueue`) and the valid names |
| `effective_priority(queue_name, task_priority)` | `u32`: `task_priority` when given, else the queue's configured priority, else 100 |

A task registration follows the queue rules of the Python client:

- In `Default` mode, a task that names a queue is refused, `default` included (`HRS-200`).
- In `Custom` mode, a task that names no queue is refused (`HRS-200`), and an unknown queue is refused with `HRS-103`.

## Registration and State

| Method | Does |
|--------|------|
| `register(name, task)` | Registers a task built with `async_task_fn!` or `blocking_task_fn!`, on the queue that its options name. The `#[horsies::task]` attribute generates a `register` function that calls it. Refuses an empty or repeated name, a definition-time `good_until`, a `cancel_grace_ms` outside 100 to 10,000 ms (`HRS-111`), and a queue that the queue mode does not admit; after a refusal nothing is registered |
| `register_with_queue(name, task, queue)` | Registers on `queue` in place of the queue of the options |
| `provide(value)` | Provides a value of type `T` to task bodies, which read it with `TaskRuntime::state::<T>()`. Refuses a second value of one type (wrap it in a newtype) and a value provided after a body read the state |
| `discover(registrars)` | Runs each registrar function on the app in order and stops at the first refusal |
| `task_runtime()` | The `TaskRuntime` that task bodies take as their first parameter |
| `workflow_builder(name)` | A `WorkflowSpecBuilder` whose task nodes resolve against the tasks of this app. See [Workflow API](/horsies/rust/concepts/workflows/workflow-api/) |
| `start_workflow::<D>()`, `start_workflow_with::<D>(params)` | Starts the definition `D` through its registration on this app. `VALIDATION_FAILED` when this app does not register `D`. See [Workflow API](/horsies/rust/concepts/workflows/workflow-api/) |

Each process builds its own state: every worker child runs `main` again. See [Defining Tasks](/horsies/rust/tasks/defining-tasks/).

The registrations belong to the app. The generated sends (`name::send(&app, ...)`) and the workflow builders of an app find a task only in that app, so two apps in one process share no registration.

## Role and Send Suppression

| Item | Does |
|------|------|
| `role()`, `set_role(AppRole)` | The role of the process: `AppRole::Producer` (a new app), `Worker` or `Scheduler`. A worker skips the schedule checks |
| `suppress_sends(bool)` | Suppresses the sends of this process (`true`) or stops suppressing them (`false`) |
| `are_sends_suppressed()` | `true` when `suppress_sends(true)` was called, or when the environment variable `HORSIES_SUPPRESS_SENDS` (`SUPPRESS_SENDS_ENV`) is `1`. The variable is read at each call |

A suppressed send returns `TaskSendError::Suppressed` and writes nothing.

## Refusals

A refusal of the config, of a registration or of `provide` is a `HorsiesError`: an `HorsiesErrorCode` (`HRS-xxx`) and its `HorsiesErrorCategory` where the refusal has one, the message, notes and help text. A `ValidationReport` collects the refusals of one phase. Both clients print the same codes; the codes are in the [Errors Reference](/horsies/tasks/errors/#config-error-codes-horsieserror).
