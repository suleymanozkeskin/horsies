//! What a live worker writes into the registry again when the worker that wrote
//! it last is gone.
//!
//! The registry belongs to the newest live worker. Each registration writes the
//! whole declaration of its worker, and `horsies_cluster_settings.registered_by`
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
//!   the set of another service. `horsies_schedule_sets.registered_by` names the
//!   worker that wrote the set last. A live worker that declares the set writes
//!   its schedules again when that worker is gone or older. A worker that
//!   declares no set writes no schedule.
//!
//! A worker reads what it has to write in one statement, with no lock
//! ([`read_registry_duty`]). Only a worker that has to write takes the locks of
//! a registration, and it reads again under them ([`do_registry_duty`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tokio_postgres::{Client, IsolationLevel, Row, Transaction};

use super::{
    ensure_retention_classes_in_tx, lock_code_schedules_in_tx, lock_registry_in_tx,
    write_code_schedules_in_tx, write_declaration_in_tx, write_tasks_in_tx, CodeSchedules,
    DeclarationWriter, RegisteredIds, RegistrationError, RegistrationRequest, TaskDeclaration,
    REGISTRY_REFRESH_INTERVAL,
};
use crate::broker::core_rows::{first_row, StatementLog};
use crate::core::value_codec::ValueCodec;
use crate::db::{CheckoutClass, CorePool, ParameterType, TypedStatement};

#[cfg(test)]
mod tests;

/// The time that the newest live worker has to write the registry of a worker
/// that is gone, before an older worker writes it: two refresh intervals, so one
/// failed refresh of the newest worker does not give the registry to an older
/// one.
pub(crate) const REGISTRY_HANDOVER_TIME: Duration = REGISTRY_REFRESH_INTERVAL.saturating_mul(2);

/// The worker `$1`, the worker that wrote the registry last, the newest live
/// worker, and the tasks of `$2` and the schedule set `$3` whose registrant is
/// gone or older than `$1`. A null `$3` names no set. No row when `$1` never
/// registered.
static READ_REGISTRY_OWNER: TypedStatement = TypedStatement::new(
    "registry_read_owner",
    "SELECT \
         (me.dead_at IS NULL AND me.stopped_at IS NULL) AS this_worker_is_live, \
         s.registered_by AS last_writer, \
         coalesce(w.dead_at, w.stopped_at) AS last_writer_gone_at, \
         horsies.horsies_now() AS read_at, \
         ( \
             SELECT max(n.worker_id) FROM horsies.horsies_workers n \
             WHERE n.dead_at IS NULL AND n.stopped_at IS NULL \
         ) AS newest_live_worker, \
         ARRAY( \
             SELECT t.name \
             FROM horsies.horsies_task_names t \
             JOIN horsies.horsies_workers r ON r.worker_id = t.registered_by \
             WHERE t.name = ANY($2::text[]) \
               AND (r.dead_at IS NOT NULL OR r.stopped_at IS NOT NULL OR r.worker_id < $1) \
         ) AS tasks_to_write, \
         ( \
             SELECT c.name \
             FROM horsies.horsies_schedule_sets c \
             JOIN horsies.horsies_workers r ON r.worker_id = c.registered_by \
             WHERE c.name = $3 \
               AND (r.dead_at IS NOT NULL OR r.stopped_at IS NOT NULL OR r.worker_id < $1) \
         ) AS schedule_set_to_write \
     FROM horsies.horsies_workers me \
     CROSS JOIN horsies.horsies_cluster_settings s \
     JOIN horsies.horsies_workers w ON w.worker_id = s.registered_by \
     WHERE me.worker_id = $1",
    &[
        ParameterType::Int4,
        ParameterType::TextArray,
        ParameterType::Text,
    ],
);

/// What a refresh of the registry has to write, or wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RegistryDuty {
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

/// Reads what the worker `worker_id`, which registered `request`, has to write
/// again. One statement, no lock; writes nothing.
///
/// Errors: [`RegistrationError::WorkerNotLive`],
/// [`RegistrationError::WorkerNotRegistered`], [`RegistrationError::Statement`].
pub(crate) async fn read_registry_duty(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    request: &RegistrationRequest,
) -> Result<RegistryDuty, RegistrationError> {
    let statement = &READ_REGISTRY_OWNER;
    let names = task_names_of(request);
    let schedule_set = schedule_set_of(request);
    let bound = statement
        .bind()
        .value(&worker_id)
        .value(&names)
        .value(&schedule_set)
        .finish();
    log.log(statement);
    let rows = pool
        .query(
            CheckoutClass::Batch,
            &bound,
            pool.worker_parent_work_deadline(),
        )
        .await?;
    duty_in(first_row(rows).as_ref(), worker_id)
}

/// Reads the duty of the worker `worker_id` again under the locks of a
/// registration, and does it with `request`, the declaration that the worker
/// registered. Gives the duty that it did. One transaction.
///
/// Errors: [`RegistrationError`] of a registration, and
/// [`RegistrationError::WorkerNotLive`]. Nothing is written then, unless the
/// failure says that the outcome is unknown; the next refresh reads the duty
/// again.
pub(crate) async fn do_registry_duty(
    client: &mut Client,
    worker_id: i32,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegistryDuty, RegistrationError> {
    // The read after the lock must see the commit of the worker that held it.
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await?;
    match do_registry_duty_in_tx(&tx, worker_id, request, codec).await {
        Ok(duty) => {
            tx.commit().await?;
            Ok(duty)
        }
        Err(error) => {
            let _ = tx.rollback().await;
            Err(error)
        }
    }
}

async fn do_registry_duty_in_tx(
    tx: &Transaction<'_>,
    worker_id: i32,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<RegistryDuty, RegistrationError> {
    lock_registry_in_tx(tx).await?;
    let names = task_names_of(request);
    let row = tx
        .query_opt(
            READ_REGISTRY_OWNER.sql(),
            &[&worker_id, &names, &schedule_set_of(request)],
        )
        .await?;
    let duty = duty_in(row.as_ref(), worker_id)?;
    match &duty {
        RegistryDuty::Nothing | RegistryDuty::LeftToTheNewestWorker => {}
        RegistryDuty::WholeDeclaration => {
            lock_code_schedules_in_tx(tx, &request.code_schedules).await?;
            let writer = DeclarationWriter::LiveWorker;
            // Boxed: the state of a registration is large.
            let _ids = Box::pin(write_declaration_in_tx(
                tx, request, worker_id, writer, codec,
            ))
            .await?;
        }
        RegistryDuty::TaskRows(tasks) => {
            write_task_rows_in_tx(tx, worker_id, request, tasks).await?;
        }
        RegistryDuty::ScheduleSet(_) => {
            lock_code_schedules_in_tx(tx, &request.code_schedules).await?;
            write_schedule_set_in_tx(tx, worker_id, request, codec).await?;
        }
        RegistryDuty::TaskRowsAndScheduleSet { tasks, .. } => {
            lock_code_schedules_in_tx(tx, &request.code_schedules).await?;
            // The tasks first: a schedule reads the row of its target.
            write_task_rows_in_tx(tx, worker_id, request, tasks).await?;
            write_schedule_set_in_tx(tx, worker_id, request, codec).await?;
        }
    }
    Ok(duty)
}

/// Writes the rows of the tasks `names` of `request` again, with the worker
/// `worker_id` as their registrant.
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
    write_tasks_in_tx(tx, &tasks, &mut ids).await
}

/// Writes the schedules of the set of `request` again, with the worker
/// `worker_id` as the registrant of the set. The state rows of its schedules
/// are locked.
async fn write_schedule_set_in_tx(
    tx: &Transaction<'_>,
    worker_id: i32,
    request: &RegistrationRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<(), RegistrationError> {
    let mut ids = RegisteredIds::of_worker(worker_id);
    let writer = DeclarationWriter::LiveWorker;
    // Boxed: the state of a registration is large.
    Box::pin(write_code_schedules_in_tx(
        tx,
        &request.code_schedules,
        writer,
        codec,
        &mut ids,
    ))
    .await
}
