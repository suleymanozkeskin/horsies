//! The pure steps of a root workflow start.
//!
//! Each step takes what the statements read (the database clock, the stored
//! value limit, the retention classes, the period ranges, the registered
//! versions) and gives what the next statement needs, or the refusal of the
//! start. The engine path and the inline path of a caller's transaction both
//! call these steps, so each rule is written once. Nothing here reads or
//! writes a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use uuid::Uuid;

use super::{StartLimitDisposition, StartMode, StartWorkflowError};
use crate::broker::error::BrokerError;
use crate::history::identity::call_clock::{CallClock, IdTimeTooFar};
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::workflow_engine::limit_keying::{RegisteredLimitColumns, RegisteredRunLimit};
use crate::workflow_engine::start::{
    PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue, WorkflowStartValidationError,
};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::core::declarations::{WorkflowForm, WorkflowRunDeadline};
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::width::item_index_i32;
use perennial_core_model::wire::scalars::{every_client_reads, latest_readable_time};

/// What a start item resolves to before its version is known.
pub(super) struct ResolvedTiming {
    pub(super) started_at: DateTime<Utc>,
    pub(super) due_at: DateTime<Utc>,
    pub(super) is_delayed: bool,
    pub(super) deadline: TimingDeadline,
}

/// The deadline of a start item before its version is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TimingDeadline {
    /// The item names its deadline.
    At(DateTime<Utc>),
    /// The run takes its version's run deadline after its due time.
    OfVersion,
    /// The item chose no deadline: the run has none.
    NoDeadline,
}

/// The deadline of a started run: the start's own deadline when it names one,
/// earlier or later than the version's; otherwise the version's run deadline
/// after the due time (or none).
pub(super) fn run_deadline_of(
    start: TimingDeadline,
    version: WorkflowRunDeadline,
    due_at: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    match start {
        TimingDeadline::At(instant) => Some(instant),
        TimingDeadline::OfVersion => version.instant_after(due_at),
        TimingDeadline::NoDeadline => None,
    }
}

/// The registered facts of one workflow version that a start reads.
#[derive(Clone)]
pub(super) struct RegisteredVersionMeta {
    pub(super) workflow_version_id: i32,
    pub(super) version: i16,
    pub(super) form: WorkflowForm,
    pub(super) wake_up_priority: i16,
    /// The run limit that the version registers.
    pub(super) run_limit: Option<RegisteredRunLimit>,
    pub(super) route_id: Option<i32>,
    pub(super) run_deadline: WorkflowRunDeadline,
}

/// The run limit that version `workflow_version_id` registers, from its
/// columns. Pure.
///
/// Errors: [`StartWorkflowError::Broker`] with the contract error of
/// [`RegisteredRunLimit::of_columns`] for columns that break their CHECKs.
pub(super) fn registered_limit_of(
    workflow_version_id: i32,
    columns: RegisteredLimitColumns<'_>,
) -> Result<Option<RegisteredRunLimit>, StartWorkflowError> {
    RegisteredRunLimit::of_columns(&format!("workflow version {workflow_version_id}"), columns)
        .map_err(StartWorkflowError::from)
}

/// One row of the registered versions: a workflow name and one of its
/// versions, newest first within the name.
pub(super) struct VersionRow {
    pub(super) workflow_name: String,
    pub(super) meta: RegisteredVersionMeta,
}

/// A start item, resolved against its registered version.
pub(super) struct ResolvedWorkflowItem {
    pub(super) index: usize,
    pub(super) started_at: DateTime<Utc>,
    pub(super) due_at: DateTime<Utc>,
    pub(super) is_delayed: bool,
    pub(super) deadline: Option<DateTime<Utc>>,
    pub(super) workflow_version_id: i32,
    pub(super) version: i16,
    pub(super) form: WorkflowForm,
    pub(super) priority: i16,
    pub(super) route_id: i32,
    pub(super) run_limit_id: Option<i32>,
    pub(super) run_limit_name: Option<String>,
    pub(super) limit_key_digest: Option<Uuid>,
}

/// One row to write: the run's wake-up entry and how it holds its limit.
pub(super) struct PreparedInsertRow {
    pub(super) item_index: usize,
    pub(super) entry_due_at: DateTime<Utc>,
    pub(super) arrives_at: Option<DateTime<Utc>>,
    pub(super) parked_at: Option<DateTime<Utc>>,
    pub(super) limit_wait_seq: Option<i64>,
    pub(super) entry_deadline: Option<DateTime<Utc>>,
    pub(super) state: i16,
    pub(super) disposition: StartLimitDisposition,
}

impl PreparedInsertRow {
    /// The entry of a run with no run limit: due now, claimable at once.
    pub(super) fn unlimited(item: &ResolvedWorkflowItem) -> Self {
        Self {
            item_index: item.index,
            entry_due_at: item.due_at,
            arrives_at: None,
            parked_at: None,
            limit_wait_seq: None,
            entry_deadline: None,
            state: 1,
            disposition: StartLimitDisposition::Unlimited,
        }
    }

    /// The entry of a limited run that arrives at its limit when due (state 7).
    pub(super) fn arrives_when_due(
        item: &ResolvedWorkflowItem,
        run_limit_id: i32,
        db_now: DateTime<Utc>,
    ) -> Self {
        Self {
            item_index: item.index,
            entry_due_at: item.due_at,
            arrives_at: Some(item.due_at),
            parked_at: Some(db_now),
            limit_wait_seq: None,
            entry_deadline: None,
            state: 7,
            disposition: StartLimitDisposition::ArrivesWhenDue {
                run_limit_id,
                arrives_at: item.due_at,
            },
        }
    }
}

/// The registered stored value limit in bytes, bounded by the global maximum.
///
/// Errors: [`StartWorkflowError::ClusterSettingsNotRegistered`] when the
/// cluster has no settings row.
pub(super) fn stored_limit_of(registered: Option<i64>) -> Result<usize, StartWorkflowError> {
    let Some(limit) = registered else {
        return Err(StartWorkflowError::ClusterSettingsNotRegistered);
    };
    Ok(usize::try_from(limit)
        .unwrap_or(STORED_VALUE_MAXIMUM)
        .min(STORED_VALUE_MAXIMUM))
}

/// The sizes and the run id clock of the items of a fresh call, at the
/// database clock `db_now` and the registered stored value limit
/// `registered_limit` (the check of a call that holds its start for later).
///
/// Errors: the refusal of the first item that breaks a bound, or
/// [`StartWorkflowError::ClusterSettingsNotRegistered`].
pub(crate) fn check_start_items(
    items: &[PreparedWorkflowStart],
    db_now: CallClock,
    registered_limit: Option<i64>,
) -> Result<(), StartWorkflowError> {
    let limit = stored_limit_of(registered_limit)?;
    let mut total_bytes: usize = 0;
    for (index, item) in items.iter().enumerate() {
        check_sizes(index, item, limit, &mut total_bytes)?;
        check_run_id_clock(index, item, db_now, StartMode::Fresh)?;
    }
    Ok(())
}

/// The refusal of an item whose input, or whose batch, is over the limit.
fn check_sizes(
    index: usize,
    item: &PreparedWorkflowStart,
    limit: usize,
    total_bytes: &mut usize,
) -> Result<(), StartWorkflowError> {
    if item.encoded_input.len() > limit {
        return Err(StartWorkflowError::ValueOverRegisteredLimit {
            item_index: index,
            actual_bytes: item.encoded_input.len(),
            limit_bytes: limit,
        });
    }
    *total_bytes = total_bytes.saturating_add(item.stored_bytes());
    match *total_bytes > limit {
        true => Err(StartWorkflowError::BatchTooLarge {
            total_bytes: *total_bytes,
            limit_bytes: limit,
        }),
        false => Ok(()),
    }
}

/// The refusal of a run id that is not a UUIDv7, or whose time is too far from
/// the database clock (a fresh call only).
fn check_run_id_clock(
    index: usize,
    item: &PreparedWorkflowStart,
    db_now: CallClock,
    mode: StartMode,
) -> Result<(), StartWorkflowError> {
    let Some(id_time) = uuid7_birth_at(item.workflow_run_id) else {
        return Err(WorkflowStartValidationError::InvalidWorkflowRunId {
            id: item.workflow_run_id,
        }
        .into());
    };
    match (mode, db_now.check_id_time(id_time)) {
        (StartMode::Fresh, Err(IdTimeTooFar { from })) => {
            Err(StartWorkflowError::ClientClockSkewTooLarge {
                item_index: index,
                workflow_run_id: item.workflow_run_id,
                id_time,
                db_now: from,
            })
        }
        (StartMode::Fresh, Ok(())) | (StartMode::Repeat, _) => Ok(()),
    }
}

/// The due time of an item of a call at the database time `called_at`: never
/// before the call, so the `due_at >= started_at` check of the row holds under
/// a slow client clock.
fn due_of(
    index: usize,
    item: &PreparedWorkflowStart,
    called_at: DateTime<Utc>,
) -> Result<DateTime<Utc>, StartWorkflowError> {
    let over_maximum =
        |delay_secs: u64| WorkflowStartValidationError::DueTimeOverMaximum { delay_secs };
    let due_at = match item.due {
        WorkflowStartDue::Immediate => called_at,
        WorkflowStartDue::At(at) => at.max(called_at),
        WorkflowStartDue::AfterDelay(delay) => {
            let delta =
                ChronoDuration::from_std(delay).map_err(|_| over_maximum(delay.as_secs()))?;
            called_at
                .checked_add_signed(delta)
                .ok_or_else(|| over_maximum(delay.as_secs()))?
        }
    };
    match every_client_reads(due_at) {
        true => Ok(due_at),
        false => Err(StartWorkflowError::DueTimeOverMaximum {
            item_index: index,
            due_at,
            latest: latest_readable_time(),
        }),
    }
}

/// The deadline of an item, which must be after its due time.
fn deadline_of(
    index: usize,
    item: &PreparedWorkflowStart,
    due_at: DateTime<Utc>,
) -> Result<TimingDeadline, StartWorkflowError> {
    let not_after = |deadline: DateTime<Utc>| StartWorkflowError::DeadlineNotAfterDueTime {
        item_index: index,
        due_at,
        deadline,
    };
    match item.deadline {
        WorkflowStartDeadline::OfVersion => Ok(TimingDeadline::OfVersion),
        WorkflowStartDeadline::NoDeadline => Ok(TimingDeadline::NoDeadline),
        WorkflowStartDeadline::At(instant) => match instant <= due_at {
            true => Err(not_after(instant)),
            false => Ok(TimingDeadline::At(instant)),
        },
        WorkflowStartDeadline::AfterDue(duration) => {
            if duration.is_zero() {
                return Err(not_after(due_at));
            }
            let delta = ChronoDuration::from_std(duration)
                .map_err(|_| WorkflowStartValidationError::DeadlineNotAfterDueTime)?;
            let instant = due_at
                .checked_add_signed(delta)
                .ok_or(WorkflowStartValidationError::DeadlineNotAfterDueTime)?;
            match instant <= due_at {
                true => Err(not_after(instant)),
                false => Ok(TimingDeadline::At(instant)),
            }
        }
    }
}

/// The sizes, the run id clock and the timing of every item, at the database
/// clock `db_now`. A run starts at the start of its transaction. Its due time
/// and its delay count from the time of the call ([`CallClock::counts_from`]),
/// which can be long after it.
///
/// Errors: the refusal of the first item that breaks a bound.
pub(super) fn resolve_timings(
    items: &[PreparedWorkflowStart],
    db_now: CallClock,
    limit: usize,
    mode: StartMode,
) -> Result<Vec<ResolvedTiming>, StartWorkflowError> {
    let mut total_bytes: usize = 0;
    let mut timings = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        check_sizes(index, item, limit, &mut total_bytes)?;
        check_run_id_clock(index, item, db_now, mode)?;
        let called_at = db_now.counts_from();
        let due_at = due_of(index, item, called_at)?;
        let deadline = deadline_of(index, item, due_at)?;
        timings.push(ResolvedTiming {
            started_at: db_now.transaction_start,
            due_at,
            is_delayed: due_at > called_at,
            deadline,
        });
    }
    Ok(timings)
}

/// The items that need a period range: their position, class and run id, as
/// the range statement takes them.
pub(super) struct PeriodEntries {
    pub(super) indexes: Vec<i32>,
    pub(super) classes: Vec<i16>,
    pub(super) ids: Vec<Uuid>,
}

/// The workflow-family retention classes of the items, as the retention class
/// statement reads them: `(family, kind)` of each class id.
pub(super) type ClassKinds = HashMap<i16, (i16, i16)>;

/// The family code of the workflow retention classes.
const WORKFLOW_FAMILY: i16 = 2;
/// The kind code of a period class.
const PERIOD_KIND: i16 = 1;
/// The kind code of a class kept forever.
const FOREVER_KIND: i16 = 2;

/// The items that need a period range, and the check that every item has a
/// workflow-family class.
///
/// Errors: [`StartWorkflowError::RetentionClassNotRegistered`] for the first
/// item with no class, or with a class of another family.
pub(super) fn period_entries(
    items: &[PreparedWorkflowStart],
    class_kinds: &ClassKinds,
) -> Result<PeriodEntries, StartWorkflowError> {
    let mut entries = PeriodEntries {
        indexes: Vec::new(),
        classes: Vec::new(),
        ids: Vec::new(),
    };
    for (index, item) in items.iter().enumerate() {
        match class_kinds.get(&item.retention_class_id).copied() {
            Some((WORKFLOW_FAMILY, PERIOD_KIND)) => {
                entries.indexes.push(item_index_i32(index));
                entries.classes.push(item.retention_class_id);
                entries.ids.push(item.workflow_run_id);
            }
            Some((WORKFLOW_FAMILY, FOREVER_KIND)) => {}
            Some(_) | None => {
                return Err(StartWorkflowError::RetentionClassNotRegistered {
                    item_index: index,
                    retention_class_id: item.retention_class_id,
                })
            }
        }
    }
    Ok(entries)
}

/// The forever classes of `class_kinds`. Pure.
pub(super) fn forever_classes(class_kinds: &ClassKinds) -> BTreeSet<i16> {
    class_kinds
        .iter()
        .filter(|(_class, kind)| **kind == (WORKFLOW_FAMILY, FOREVER_KIND))
        .map(|(class, _kind)| *class)
        .collect()
}

/// Refuses the first item whose class is in `unopened`, the forever classes
/// whose partitions do not exist yet. A forever class has no range, so the
/// refusal names none: the next coverage pass opens the class. Pure.
///
/// Errors: [`StartWorkflowError::IdRangeNotOpen`].
pub(super) fn refuse_unopened_classes(
    items: &[PreparedWorkflowStart],
    unopened: &BTreeSet<i16>,
) -> Result<(), StartWorkflowError> {
    let refused = items
        .iter()
        .enumerate()
        .find(|(_index, item)| unopened.contains(&item.retention_class_id));
    match refused {
        Some((item_index, item)) => Err(StartWorkflowError::IdRangeNotOpen {
            item_index,
            retention_class_id: item.retention_class_id,
            range_id: None,
        }),
        None => Ok(()),
    }
}

/// The period range of each item that has one, and the distinct ranges, sorted.
pub(super) struct RangeAssignments {
    pub(super) of_item: HashMap<usize, i32>,
    pub(super) sorted: Vec<i32>,
}

/// The assignments of `(item index, range)` rows.
///
/// Errors: [`StartWorkflowError::IdRangeNotOpen`] for an item with no range.
pub(super) fn range_assignments(
    items: &[PreparedWorkflowStart],
    rows: &[(usize, Option<i32>)],
) -> Result<RangeAssignments, StartWorkflowError> {
    let mut of_item = HashMap::new();
    let mut distinct = BTreeSet::new();
    for &(index, range) in rows {
        let Some(range) = range else {
            return Err(StartWorkflowError::IdRangeNotOpen {
                item_index: index,
                retention_class_id: class_of_row_item(items, index)?,
                range_id: None,
            });
        };
        of_item.insert(index, range);
        distinct.insert(range);
    }
    Ok(RangeAssignments {
        of_item,
        sorted: distinct.into_iter().collect(),
    })
}

/// The retention class of the item that a range row names.
///
/// Errors: [`StartWorkflowError::Broker`] with a shape error when the row
/// names an index outside the batch (the rows come from the items, so the
/// answer breaks its contract); no class is made up.
fn class_of_row_item(
    items: &[PreparedWorkflowStart],
    index: usize,
) -> Result<i16, StartWorkflowError> {
    items
        .get(index)
        .map(|item| item.retention_class_id)
        .ok_or_else(|| {
            StartWorkflowError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
                statement: "workflow_start_resolve_ranges",
                reason: format!(
                    "a range row names item {index} of a batch of {} items",
                    items.len()
                ),
            }))
        })
}

/// The refusal of ranges that the admission found closed; nothing when
/// `not_open` is empty.
///
/// Errors: [`StartWorkflowError::IdRangeNotOpen`] for the first item that
/// holds a closed range; [`StartWorkflowError::Broker`] with a shape error
/// when no item holds one (the admission was asked about the ranges of the
/// items only, so the answer breaks its contract and names no item).
pub(super) fn closed_range_refusal(
    items: &[PreparedWorkflowStart],
    ranges: &RangeAssignments,
    not_open: &[i32],
) -> Result<(), StartWorkflowError> {
    if not_open.is_empty() {
        return Ok(());
    }
    let closed: BTreeSet<i32> = not_open.iter().copied().collect();
    let failing = (0..items.len()).find(|index| {
        ranges
            .of_item
            .get(index)
            .is_some_and(|range| closed.contains(range))
    });
    match failing {
        Some(failing) => Err(StartWorkflowError::IdRangeNotOpen {
            item_index: failing,
            retention_class_id: class_of_row_item(items, failing)?,
            range_id: ranges.of_item.get(&failing).copied(),
        }),
        None => Err(StartWorkflowError::Broker(BrokerError::RowDecode(
            RowDecodeError::Shape {
                statement: "workflow_start_admit_id_ranges",
                reason: format!(
                    "the admission refused ranges {not_open:?} and no item of the batch holds one"
                ),
            },
        ))),
    }
}

/// The registered version of an item, by name and version (or the newest).
/// Borrows `item.workflow_name` without cloning it on lookup.
fn version_of<'a>(
    item: &PreparedWorkflowStart,
    by_name_version: &HashMap<(&'a str, i16), &'a RegisteredVersionMeta>,
    latest_by_name: &HashMap<&'a str, &'a RegisteredVersionMeta>,
) -> Option<&'a RegisteredVersionMeta> {
    match item.version {
        Some(version) => by_name_version
            .get(&(item.workflow_name.as_str(), version))
            .copied(),
        None => latest_by_name.get(item.workflow_name.as_str()).copied(),
    }
}

/// The run limit of an item: its id, its name and its key digest.
type ResolvedLimit = (Option<i32>, Option<String>, Option<Uuid>);

/// The run limit of an item, checked against the limit that its version
/// registers: its id, its name and its key digest.
fn limit_of(
    index: usize,
    item: &PreparedWorkflowStart,
    meta: &RegisteredVersionMeta,
) -> Result<ResolvedLimit, StartWorkflowError> {
    match (&item.declared_run_limit, &meta.run_limit) {
        (None, None) => Ok((None, None, None)),
        (Some(declared), Some(registered))
            if declared.binds(&registered.limit_name, &registered.keying) =>
        {
            Ok((
                Some(registered.run_limit_id),
                Some(registered.limit_name.clone()),
                Some(declared.limit_key_digest),
            ))
        }
        _ => Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
            item_index: index,
            workflow_name: item.workflow_name.clone(),
            version: meta.version,
        }),
    }
}

/// The items resolved against their registered versions.
///
/// Errors: [`StartWorkflowError::WorkflowVersionNotRegistered`],
/// [`StartWorkflowError::WakeUpRouteNotRegistered`],
/// [`StartWorkflowError::DeadlineOverMaximum`] and
/// [`StartWorkflowError::RunLimitOfDefinitionDiffers`] for the first item that
/// fails.
pub(super) fn resolve_items(
    items: &[PreparedWorkflowStart],
    rows: &[VersionRow],
    timings: Vec<ResolvedTiming>,
) -> Result<Vec<ResolvedWorkflowItem>, StartWorkflowError> {
    let mut by_name_version: HashMap<(&str, i16), &RegisteredVersionMeta> =
        HashMap::with_capacity(rows.len());
    let mut latest_by_name: HashMap<&str, &RegisteredVersionMeta> = HashMap::new();
    for row in rows {
        latest_by_name
            .entry(row.workflow_name.as_str())
            .or_insert(&row.meta);
        by_name_version.insert((row.workflow_name.as_str(), row.meta.version), &row.meta);
    }
    let mut resolved = Vec::with_capacity(items.len());
    for (index, (item, timing)) in items.iter().zip(timings).enumerate() {
        let Some(meta) = version_of(item, &by_name_version, &latest_by_name) else {
            return Err(StartWorkflowError::WorkflowVersionNotRegistered {
                item_index: index,
                workflow_name: item.workflow_name.clone(),
                version: item.version,
            });
        };
        let Some(route_id) = meta.route_id else {
            return Err(StartWorkflowError::WakeUpRouteNotRegistered {
                item_index: index,
                workflow_name: item.workflow_name.clone(),
                version: meta.version,
            });
        };
        let deadline = run_deadline_of(timing.deadline, meta.run_deadline, timing.due_at);
        if let Some(late) = deadline.filter(|instant| !every_client_reads(*instant)) {
            return Err(StartWorkflowError::DeadlineOverMaximum {
                item_index: index,
                deadline: late,
                latest: latest_readable_time(),
            });
        }
        let (run_limit_id, run_limit_name, limit_key_digest) = limit_of(index, item, meta)?;
        resolved.push(ResolvedWorkflowItem {
            index,
            started_at: timing.started_at,
            due_at: timing.due_at,
            is_delayed: timing.is_delayed,
            deadline,
            workflow_version_id: meta.workflow_version_id,
            version: meta.version,
            form: meta.form,
            priority: item.priority_override.unwrap_or(meta.wake_up_priority),
            route_id,
            run_limit_id,
            run_limit_name,
            limit_key_digest,
        });
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::enqueue::{DeclaredRunLimitBinding, RunLimitKeying};
    use crate::workflow_engine::start::{
        PreparedWorkflowStart, WorkflowStartDeadline, WorkflowStartDue,
    };
    use perennial_core_model::core::declarations::{WorkflowForm, WorkflowRunDeadline};

    fn meta(key_field: &str) -> RegisteredVersionMeta {
        RegisteredVersionMeta {
            workflow_version_id: 3,
            version: 1,
            form: WorkflowForm::Graph,
            wake_up_priority: 50,
            run_limit: Some(RegisteredRunLimit {
                run_limit_id: 7,
                limit_name: "per_tenant".to_owned(),
                keying: RunLimitKeying::InputField {
                    key_field: key_field.to_owned(),
                },
            }),
            route_id: Some(4),
            run_deadline: WorkflowRunDeadline::NoDeadline,
        }
    }

    fn start() -> PreparedWorkflowStart {
        PreparedWorkflowStart {
            workflow_run_id: Uuid::from_u128(1),
            workflow_name: "wf.lim".to_owned(),
            version: Some(1),
            priority_override: None,
            retention_class_id: 2,
            request_digest: Uuid::from_u128(3),
            encoded_input: b"{}".to_vec(),
            started_at: DateTime::<Utc>::UNIX_EPOCH,
            due: WorkflowStartDue::Immediate,
            deadline: WorkflowStartDeadline::OfVersion,
            once: None,
            declared_run_limit: Some(DeclaredRunLimitBinding::input_field(
                "per_tenant",
                "tenant",
                br#""acme""#,
            )),
            trace: None,
        }
    }

    #[test]
    fn a_workflow_start_keys_by_the_key_field_that_the_registered_limit_stores() {
        let item = start();
        let (id, name, digest) = limit_of(0, &item, &meta("tenant")).expect("matching");
        assert_eq!((id, name), (Some(7), Some("per_tenant".to_owned())));
        assert_eq!(
            digest,
            Some(
                DeclaredRunLimitBinding::input_field("per_tenant", "tenant", br#""acme""#)
                    .limit_key_digest
            )
        );
        let mut wrong = start();
        wrong.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
            "per_tenant",
            "other",
            br#""acme""#,
        ));
        let Err(StartWorkflowError::RunLimitOfDefinitionDiffers {
            workflow_name,
            version,
            ..
        }) = limit_of(0, &wrong, &meta("tenant"))
        else {
            panic!("another key field must not bind");
        };
        assert_eq!((workflow_name.as_str(), version), ("wf.lim", 1));
    }
    /// A start of the retention class `class`.
    fn start_in_class(class: i16) -> PreparedWorkflowStart {
        let mut item = start();
        item.retention_class_id = class;
        item
    }

    /// The refusal names the first item that holds a closed range, with that
    /// item's class.
    #[test]
    fn a_closed_range_is_the_refusal_of_the_start_that_holds_it() {
        let items = [start_in_class(1), start_in_class(2), start_in_class(3)];
        let ranges = range_assignments(&items, &[(0, Some(10)), (1, Some(11)), (2, Some(12))])
            .expect("every item has a range");
        let refused = closed_range_refusal(&items, &ranges, &[11, 12]);
        assert!(
            matches!(
                refused,
                Err(StartWorkflowError::IdRangeNotOpen {
                    item_index: 1,
                    retention_class_id: 2,
                    range_id: Some(11)
                })
            ),
            "{refused:?}"
        );
        assert!(closed_range_refusal(&items, &ranges, &[]).is_ok());
    }

    /// A refused range that no start holds is a shape error: it names no
    /// item, and no class is made up.
    #[test]
    fn a_closed_range_that_no_start_holds_is_a_shape_error_and_names_no_item() {
        let items = [start_in_class(1)];
        let ranges = range_assignments(&items, &[(0, Some(10))]).expect("a range");
        let refused = closed_range_refusal(&items, &ranges, &[99]);
        assert!(
            matches!(
                refused,
                Err(StartWorkflowError::Broker(BrokerError::RowDecode(
                    RowDecodeError::Shape { .. }
                )))
            ),
            "{refused:?}"
        );
    }

    /// A start with no range names its own class; a row that names an item
    /// outside the batch is a shape error, never class 0.
    #[test]
    fn a_range_row_of_no_item_is_a_shape_error_and_never_class_zero() {
        let items = [start_in_class(5)];
        let refused = range_assignments(&items, &[(0, None)]);
        assert!(
            matches!(
                refused,
                Err(StartWorkflowError::IdRangeNotOpen {
                    item_index: 0,
                    retention_class_id: 5,
                    range_id: None
                })
            ),
            "{:?}",
            refused.err()
        );
        let outside = range_assignments(&items, &[(3, None)]);
        assert!(
            matches!(
                outside,
                Err(StartWorkflowError::Broker(BrokerError::RowDecode(
                    RowDecodeError::Shape { .. }
                )))
            ),
            "{:?}",
            outside.err()
        );
    }

    /// Resolving 500 versioned workflow starts borrows workflow names directly
    /// from the rows and items without cloning names or version metadata.
    #[test]
    fn resolve_items_borrows_workflow_names_and_version_meta_across_500_items() {
        let now = Utc::now();
        let rows: Vec<VersionRow> = (0..10_i16)
            .map(|idx| VersionRow {
                workflow_name: format!("wf_{idx}"),
                meta: RegisteredVersionMeta {
                    workflow_version_id: 100 + i32::from(idx),
                    version: 1,
                    form: WorkflowForm::DurableFunction,
                    wake_up_priority: idx,
                    run_limit: None,
                    route_id: Some(200 + i32::from(idx)),
                    run_deadline: WorkflowRunDeadline::NoDeadline,
                },
            })
            .collect();

        let mut items = Vec::with_capacity(500);
        let mut timings = Vec::with_capacity(500);
        for index in 0..500_usize {
            let wf_idx = index % 10;
            items.push(PreparedWorkflowStart {
                workflow_run_id: Uuid::from_u128(index as u128 + 1),
                workflow_name: format!("wf_{wf_idx}"),
                version: Some(1),
                retention_class_id: 1,
                encoded_input: vec![0, b'{', b'}'],
                declared_run_limit: None,
                priority_override: None,
                due: WorkflowStartDue::Immediate,
                deadline: WorkflowStartDeadline::OfVersion,
                once: None,
                trace: None,
                request_digest: Uuid::nil(),
                started_at: now,
            });
            timings.push(ResolvedTiming {
                started_at: now,
                due_at: now,
                is_delayed: false,
                deadline: TimingDeadline::NoDeadline,
            });
        }

        // Verify direct borrowed lookup pointers before passing rows to resolve_items.
        let mut by_name_version: HashMap<(&str, i16), &RegisteredVersionMeta> =
            HashMap::with_capacity(rows.len());
        let mut latest_by_name: HashMap<&str, &RegisteredVersionMeta> = HashMap::new();
        for row in &rows {
            latest_by_name
                .entry(row.workflow_name.as_str())
                .or_insert(&row.meta);
            by_name_version.insert((row.workflow_name.as_str(), row.meta.version), &row.meta);
        }
        for (index, item) in items.iter().enumerate() {
            let expected = &rows[index % 10].meta;
            let found = version_of(item, &by_name_version, &latest_by_name).expect("version");
            assert!(
                std::ptr::eq(found, expected),
                "lookup must borrow RegisteredVersionMeta directly without cloning"
            );
        }

        let resolved = resolve_items(&items, &rows, timings).expect("500 items resolve");
        assert_eq!(resolved.len(), 500);
        for (index, item) in resolved.iter().enumerate() {
            assert_eq!(item.workflow_version_id, 100 + (index % 10) as i32);
            assert_eq!(item.route_id, 200 + (index % 10) as i32);
        }
    }
}
