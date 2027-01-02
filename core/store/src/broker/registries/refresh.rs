//! What a live worker writes into the registry again when the worker that wrote
//! it last is gone.
//!
//! The registry belongs to the newest live worker. Each registration writes the
//! whole declaration of its worker, and `perennial_cluster_settings.registered_by`
//! names the worker that wrote the registry last, because each write of a whole
//! declaration writes that row. When that worker is gone (declared dead or
//! stopped), the newest live worker writes its declaration again. So a late
//! start of an old build replaces the caps and the signal bounds of a newer
//! build only while the old worker lives.
//!
//! - The newest live worker has [`REGISTRY_HANDOVER_TIME`] to write. After it
//!   any live worker writes, because the newest one can be live and refresh no
//!   more: its refresh ends when its drain starts, and a drain can take hours.
//!   A newer worker takes the registry back from an older one.
//! - The last writer has no say in a task that it does not declare: the task of
//!   another service on the same database, or a task that a newer build
//!   dropped. When the registrant of such a task is gone, a live worker that
//!   declares the task writes its row again. A newer such worker takes the row
//!   back from an older one.
//! - The same holds for a schedule set that the last writer does not declare:
//!   the set of another service. `perennial_schedule_sets.registered_by` names the
//!   worker that wrote the set last. A live worker that declares the set writes
//!   its schedules again when that worker is gone or older. A worker that
//!   declares no set writes no schedule.
//!
//! A worker reads what it has to write in one statement, with no lock
//! ([`read_registry_duty`]). Only a worker that has to write takes the locks of
//! a registration, and it reads again under them ([`do_registry_duty`]).
//!
//! A refresh writes in two transactions: first the queues, limits, tasks,
//! workflows and cluster settings that are its duty, then the schedules of its
//! set, which read the rows of their targets. A name that another set or data
//! owns refuses the set alone; a start of a worker writes both in one
//! transaction, and such a name refuses the start. What is true after a failure:
//!
//! - The first transaction is refused or fails: nothing of it is written, and
//!   the schedules are not tried. The next refresh reads the duty again.
//! - The worker dies between the two, or the second one is refused or fails:
//!   the rows of the first one stay. The set keeps its old schedules and its old
//!   registrant, which is gone or older. So the set stays a duty: the next
//!   refresh of a live worker that declares it writes it. That is this worker,
//!   or, after its death, another one. While no live worker declares the set, it
//!   keeps its old schedules.
//! - A failure can leave the outcome of its commit unknown. The next refresh
//!   reads what is stored: the registrant of a row that was written is live.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::{Client, IsolationLevel, Row, Transaction};

use super::{
    batched_rows, ensure_retention_classes_in_tx, lock_code_schedules_in_tx, lock_registry_in_tx,
    write_code_schedules_in_tx, write_declaration_in_tx, write_tasks_in_tx, DeclarationWriter,
    RegisteredIds, RegistrationError, RegistrationRequest, SchedulesOfDeclaration,
    WorkerRegistration, REGISTRY_REFRESH_INTERVAL,
};
use crate::broker::core_rows::{first_row, StatementLog};
use perennial_core_db::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};
use perennial_core_model::core::declarations::{CodeSchedules, TaskDeclaration};
use perennial_core_model::core::value_codec::ValueCodec;

#[cfg(test)]
mod tests;

/// The time that the newest live worker has to write the registry of a worker
/// that is gone, before an older worker writes it: two refresh intervals, so one
/// failed refresh of the newest worker does not give the registry to an older
/// one.
pub(crate) const REGISTRY_HANDOVER_TIME: Duration = REGISTRY_REFRESH_INTERVAL.saturating_mul(2);

/// The worker `$1`, the worker that wrote the registry last, the newest live
/// worker, and the tasks of `$2` and the schedule set `$3` whose registrant is
/// gone or older than `$1`. A null `$3` names no set. No row when no
/// registration has the number `$1` and the start time `$4`.
static READ_REGISTRY_OWNER: TypedStatement = TypedStatement::new(
    "registry_read_owner",
    "SELECT \
         (me.dead_at IS NULL AND me.stopped_at IS NULL) AS this_worker_is_live, \
         s.registered_by AS last_writer, \
         coalesce(w.dead_at, w.stopped_at) AS last_writer_gone_at, \
         perennial.perennial_now() AS read_at, \
         ( \
             SELECT max(n.worker_id) FROM perennial.perennial_workers n \
             WHERE n.dead_at IS NULL AND n.stopped_at IS NULL \
         ) AS newest_live_worker, \
         ARRAY( \
             SELECT t.name \
             FROM perennial.perennial_task_names t \
             JOIN perennial.perennial_workers r ON r.worker_id = t.registered_by \
             WHERE t.name = ANY($2::text[]) \
               AND (r.dead_at IS NOT NULL OR r.stopped_at IS NOT NULL OR r.worker_id < $1) \
         ) AS tasks_to_write, \
         ( \
             SELECT c.name \
             FROM perennial.perennial_schedule_sets c \
             JOIN perennial.perennial_workers r ON r.worker_id = c.registered_by \
             WHERE c.name = $3 \
               AND (r.dead_at IS NOT NULL OR r.stopped_at IS NOT NULL OR r.worker_id < $1) \
         ) AS schedule_set_to_write \
     FROM perennial.perennial_workers me \
     CROSS JOIN perennial.perennial_cluster_settings s \
     JOIN perennial.perennial_workers w ON w.worker_id = s.registered_by \
     WHERE me.worker_id = $1 AND me.booted_at = $4",
    &[
        ParameterType::Int4,
        ParameterType::TextArray,
        ParameterType::Text,
        ParameterType::Timestamptz,
    ],
);

/// What a refresh of the registry has to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistryDuty {
    /// Nothing: the last writer is live and not older than this worker, and so
    /// is the registrant of each of its tasks and of its schedule set.
    Nothing,
    /// Nothing yet: the last writer is gone, and the newest live worker has
    /// [`REGISTRY_HANDOVER_TIME`] to write.
    LeftToTheNewestWorker,
    /// The whole declaration of this worker.
    WholeDeclaration,
    /// The rows of these tasks, which the last writer does not declare.
    TaskRows(Vec<String>),
    /// The schedules of the set with this name, which the last writer does not
    /// declare.
    ScheduleSet(String),
    /// The rows of these tasks and the schedules of this set, which the last
    /// writer does not declare.
    TaskRowsAndScheduleSet {
        tasks: Vec<String>,
        schedule_set: String,
    },
}

impl RegistryDuty {
    /// The duty of a worker while the last writer is live and not older: what
    /// the last writer does not declare. Pure.
    fn beside_the_last_writer(tasks: Vec<String>, schedule_set: Option<String>) -> Self {
        match (tasks.is_empty(), schedule_set) {
            (true, None) => Self::Nothing,
            (false, None) => Self::TaskRows(tasks),
            (true, Some(schedule_set)) => Self::ScheduleSet(schedule_set),
            (false, Some(schedule_set)) => Self::TaskRowsAndScheduleSet {
                tasks,
                schedule_set,
            },
        }
    }
}

/// The worker that wrote the registry last.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LastWriter {
    Live { worker_id: i32 },
    Gone { since: Duration },
}

/// The facts of one read of the registry for one worker.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RegistryOwner {
    this_worker_is_live: bool,
    last_writer: LastWriter,
    newest_live_worker: Option<i32>,
    tasks_to_write: Vec<String>,
    /// The set of the worker; none when it declares no set, or when the
    /// registrant of the set is live and not older.
    schedule_set_to_write: Option<String>,
}

impl RegistryOwner {
    fn of_row(row: &Row) -> Result<Self, RegistrationError> {
        let read_at: DateTime<Utc> = row.try_get("read_at")?;
        let gone_at: Option<DateTime<Utc>> = row.try_get("last_writer_gone_at")?;
        Ok(Self {
            this_worker_is_live: row.try_get("this_worker_is_live")?,
            last_writer: match gone_at {
                None => LastWriter::Live {
                    worker_id: row.try_get("last_writer")?,
                },
                // The end can be later than `read_at`, the start of the transaction that reads.
                Some(gone_at) => LastWriter::Gone {
                    since: (read_at - gone_at).to_std().unwrap_or(Duration::ZERO),
                },
            },
            newest_live_worker: row.try_get("newest_live_worker")?,
            tasks_to_write: row.try_get("tasks_to_write")?,
            schedule_set_to_write: row.try_get("schedule_set_to_write")?,
        })
    }

    /// The duty of the worker `worker_id`. Pure.
    ///
    /// Errors: [`RegistrationError::WorkerNotLive`].
    fn duty_of(self, worker_id: i32) -> Result<RegistryDuty, RegistrationError> {
        if !self.this_worker_is_live {
            return Err(RegistrationError::WorkerNotLive { worker_id });
        }
        Ok(match self.last_writer {
            LastWriter::Live { worker_id: writer } if writer < worker_id => {
                RegistryDuty::WholeDeclaration
            }
            LastWriter::Live { .. } => RegistryDuty::beside_the_last_writer(
                self.tasks_to_write,
                self.schedule_set_to_write,
            ),
            LastWriter::Gone { since }
                if self.newest_live_worker == Some(worker_id)
                    || since >= REGISTRY_HANDOVER_TIME =>
            {
                RegistryDuty::WholeDeclaration
            }
            LastWriter::Gone { .. } => RegistryDuty::LeftToTheNewestWorker,
        })
    }
}

/// The duty that `row`, the answer of [`READ_REGISTRY_OWNER`], gives the worker
/// `worker_id`. Pure.
fn duty_in(row: Option<&Row>, worker_id: i32) -> Result<RegistryDuty, RegistrationError> {
    match row {
        Some(row) => RegistryOwner::of_row(row)?.duty_of(worker_id),
        None => Err(RegistrationError::WorkerNotRegistered { worker_id }),
    }
}

fn task_names_of(request: &RegistrationRequest) -> Vec<&str> {
    request
        .tasks
        .iter()
        .map(|task| task.name.as_str())
        .collect()
}

/// The name of the schedule set of `request`, as the parameter of
/// [`READ_REGISTRY_OWNER`]: null without a set.
fn schedule_set_of(request: &RegistrationRequest) -> Option<&str> {
    match &request.code_schedules {
        CodeSchedules::NoSet => None,
        CodeSchedules::Set(set) => Some(set.name.as_str()),
    }
}

/// Reads what the worker of `registration`, which registered `request`, has to write
/// again. One statement, no lock; writes nothing. A registration that the database
/// lost has no duty: it is not registered.
///
/// Errors: [`RegistrationError::WorkerNotLive`],
/// [`RegistrationError::WorkerNotRegistered`], [`RegistrationError::Statement`].
pub async fn read_registry_duty(
    pool: &CorePool,
    log: StatementLog,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
) -> Result<RegistryDuty, RegistrationError> {
    let statement = &READ_REGISTRY_OWNER;
    let names = task_names_of(request);
    let schedule_set = schedule_set_of(request);
    let bound = statement
        .bind()
        .value(&registration.worker_id)
        .value(&names)
        .value(&schedule_set)
        .value(&registration.booted_at)
        .finish();
    log.log(statement);
    let rows = pool
        .read(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    duty_in(first_row(rows).as_ref(), registration.worker_id)
}

/// Why one transaction of a refresh did not end as a success.
#[derive(Debug, thiserror::Error)]
pub enum RefreshFailure {
    /// The bound also covers the commit, so the write may be done. The
    /// connection can hold the open transaction: the caller closes it.
    #[error("the transaction did not end within its bound of {bound:?}")]
    TimeLimitPassed { bound: Duration },
    /// A rule or a statement refused the write: nothing of the transaction is
    /// written, unless a failed statement says that the outcome is unknown.
    #[error("{0}")]
    Registration(#[from] RegistrationError),
}

/// What a refresh wrote before the schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WrittenRows {
    /// No row: the schedule set was the only duty, or there was none.
    NoRow,
    /// The whole declaration of the worker, without its schedules.
    WholeDeclaration,
    /// The rows of these tasks.
    Tasks(Vec<String>),
}

/// What a refresh did with the schedule set of the worker.
#[derive(Debug)]
pub enum ScheduleSetWrite {
    /// Nothing: the worker declares no set, or the registrant of the set is
    /// live and not older.
    NotOwed,
    /// The schedules of the set with this name.
    Written(String),
    /// The schedules of the set `schedule_set` are not written, because of
    /// `cause`. What the refresh wrote before them stays.
    NotWritten {
        schedule_set: String,
        cause: RefreshFailure,
    },
}

/// What one refresh of the registry did.
#[derive(Debug)]
pub enum RefreshDone {
    /// Nothing yet: [`RegistryDuty::LeftToTheNewestWorker`].
    LeftToTheNewestWorker,
    /// The rows are committed, whatever became of the schedule set.
    Done {
        rows: WrittenRows,
        schedule_set: ScheduleSetWrite,
    },
}

/// Does the duty of the worker of `registration` with `request`, the declaration that
/// the worker registered: the rows in one transaction, then the schedules of its
/// set in a second one. Each transaction reads the duty again under the locks of
/// a registration and ends within `bound`.
///
/// Errors: [`RefreshFailure`] of the first transaction; the second one did not
/// begin. A failure of the second one is a value of [`ScheduleSetWrite`].
pub async fn do_registry_duty(
    client: &mut Client,
    bound: Duration,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RefreshDone, RefreshFailure> {
    let duty = within(bound, write_rows(client, registration, request)).await?;
    let (rows, set_to_write) = match duty {
        RegistryDuty::LeftToTheNewestWorker => return Ok(RefreshDone::LeftToTheNewestWorker),
        RegistryDuty::Nothing => (WrittenRows::NoRow, None),
        RegistryDuty::WholeDeclaration => (
            WrittenRows::WholeDeclaration,
            schedule_set_of(request).map(str::to_owned),
        ),
        RegistryDuty::TaskRows(tasks) => (WrittenRows::Tasks(tasks), None),
        RegistryDuty::ScheduleSet(schedule_set) => (WrittenRows::NoRow, Some(schedule_set)),
        RegistryDuty::TaskRowsAndScheduleSet {
            tasks,
            schedule_set,
        } => (WrittenRows::Tasks(tasks), Some(schedule_set)),
    };
    let schedule_set = match set_to_write {
        None => ScheduleSetWrite::NotOwed,
        Some(schedule_set) => {
            let write = write_schedule_set(client, registration, request, codec);
            match within(bound, write).await {
                Ok(SetDuty::Done) => ScheduleSetWrite::Written(schedule_set),
                Ok(SetDuty::NotOwed) => ScheduleSetWrite::NotOwed,
                Err(cause) => ScheduleSetWrite::NotWritten {
                    schedule_set,
                    cause,
                },
            }
        }
    };
    Ok(RefreshDone::Done { rows, schedule_set })
}

/// Runs one transaction of a refresh within `bound`.
async fn within<T>(
    bound: Duration,
    work: impl Future<Output = Result<T, RegistrationError>>,
) -> Result<T, RefreshFailure> {
    match tokio::time::timeout(bound, work).await {
        Ok(ended) => ended.map_err(RefreshFailure::Registration),
        Err(_elapsed) => Err(RefreshFailure::TimeLimitPassed { bound }),
    }
}

/// Begins a transaction of a refresh. Its read after the lock must see the
/// commit of the worker that held it.
async fn begin(client: &mut Client) -> Result<Transaction<'_>, RegistrationError> {
    Ok(client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?)
}

/// Commits `tx` when `written` is a success, else rolls it back.
async fn end<T>(
    tx: Transaction<'_>,
    written: Result<T, RegistrationError>,
) -> Result<T, RegistrationError> {
    match written {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

/// Takes the locks of a registration and reads the duty under them.
async fn duty_under_the_locks(
    tx: &Transaction<'_>,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
) -> Result<RegistryDuty, RegistrationError> {
    lock_registry_in_tx(tx).await?;
    let names = task_names_of(request);
    let row = tx
        .query_opt(
            READ_REGISTRY_OWNER.sql(),
            &[
                &registration.worker_id,
                &names,
                &schedule_set_of(request),
                &registration.booted_at,
            ],
        )
        .await?;
    duty_in(row.as_ref(), registration.worker_id)
}

/// The first transaction of a refresh: writes the rows of the duty and leaves
/// the schedules out. Gives the whole duty.
async fn write_rows(
    client: &mut Client,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
) -> Result<RegistryDuty, RegistrationError> {
    let tx = begin(client).await?;
    let written = write_rows_in_tx(&tx, registration, request).await;
    end(tx, written).await
}

async fn write_rows_in_tx(
    tx: &Transaction<'_>,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
) -> Result<RegistryDuty, RegistrationError> {
    let duty = duty_under_the_locks(tx, registration, request).await?;
    match &duty {
        RegistryDuty::Nothing
        | RegistryDuty::LeftToTheNewestWorker
        | RegistryDuty::ScheduleSet(_) => {}
        RegistryDuty::WholeDeclaration => {
            let schedules = SchedulesOfDeclaration::LeftOut;
            // Boxed: the state of a registration is large.
            let _ids = Box::pin(write_declaration_in_tx(
                tx,
                request,
                registration.worker_id,
                schedules,
            ))
            .await?;
        }
        RegistryDuty::TaskRows(tasks) | RegistryDuty::TaskRowsAndScheduleSet { tasks, .. } => {
            write_task_rows_in_tx(tx, registration.worker_id, request, tasks).await?;
        }
    }
    Ok(duty)
}

/// What the second transaction of a refresh did.
enum SetDuty {
    Done,
    /// Another worker wrote the registry or the set since the first transaction.
    NotOwed,
}

/// The second transaction of a refresh: writes the schedules of the set when the
/// set is still a duty of the worker.
async fn write_schedule_set(
    client: &mut Client,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<SetDuty, RegistrationError> {
    let tx = begin(client).await?;
    let written = write_schedule_set_in_tx(&tx, registration, request, codec).await;
    end(tx, written).await
}

async fn write_schedule_set_in_tx(
    tx: &Transaction<'_>,
    registration: WorkerRegistration,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<SetDuty, RegistrationError> {
    match duty_under_the_locks(tx, registration, request).await? {
        // A whole declaration is a duty of the next refresh, with its schedules.
        RegistryDuty::Nothing
        | RegistryDuty::LeftToTheNewestWorker
        | RegistryDuty::WholeDeclaration
        | RegistryDuty::TaskRows(_) => return Ok(SetDuty::NotOwed),
        RegistryDuty::ScheduleSet(_) | RegistryDuty::TaskRowsAndScheduleSet { .. } => {}
    }
    lock_code_schedules_in_tx(tx, &request.code_schedules).await?;
    let mut ids = RegisteredIds::of_worker(registration.worker_id);
    let writer = DeclarationWriter::LiveWorker;
    // Boxed: the state of a registration is large.
    Box::pin(write_code_schedules_in_tx(
        tx,
        &request.code_schedules,
        writer,
        (codec, request.cluster_settings.stored_value_limit),
        &mut ids,
    ))
    .await?;
    Ok(SetDuty::Done)
}

/// Writes the rows of the tasks `names` of `request` again, with the worker
/// `worker_id` as their registrant, and then the digest of the registry.
async fn write_task_rows_in_tx(
    tx: &Transaction<'_>,
    worker_id: i32,
    request: &RegistrationRequest,
    names: &[String],
) -> Result<(), RegistrationError> {
    let names: HashSet<&str> = names.iter().map(String::as_str).collect();
    let tasks: Vec<&TaskDeclaration> = request
        .tasks
        .iter()
        .filter(|task| names.contains(task.name.as_str()))
        .collect();
    let mut ids = RegisteredIds::of_worker(worker_id);
    ensure_retention_classes_in_tx(tx, &request.retention_classes, &mut ids).await?;
    write_tasks_in_tx(tx, &tasks, &mut ids).await?;
    batched_rows::ensure_priorities_of_task_routes(tx).await?;
    batched_rows::store_registry_digest(tx).await
}
