//! The pure steps that decide what a task send writes, from the rows that the
//! database gave: the due time and the deadline of each item, the retention
//! classes and period ranges, the task registrations and the claim routes.
//!
//! The send of the engine transaction and the send in the caller's transaction
//! read their rows with their own statements and then run these steps, so each
//! rule lives once.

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

use crate::broker::enqueue_task::{SendMode, SendTaskError, ADMIT_ID_RANGES};
use crate::broker::error::BrokerError;
use crate::history::enqueue::{
    PreparedTaskSend, SendValidationError, TaskSendDeadline, TaskSendDue,
};
use crate::history::identity::call_clock::{CallClock, IdTimeTooFar};
use crate::history::identity::uuid7::uuid7_birth_at;
use crate::workflow_engine::limit_keying::RegisteredRunLimit;
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_model::core::defaults::STORED_VALUE_MAXIMUM;
use perennial_core_model::core::width::item_index_i32;
use perennial_core_model::wire::scalars::{every_client_reads, latest_readable_time};

/// The registration of a task name, as `perennial_task_names` holds it.
pub(crate) struct RegisteredTaskMeta {
    pub(crate) task_name_id: i32,
    pub(crate) kind: i16,
    pub(crate) queue_id: Option<i16>,
    pub(crate) execution_mode: Option<i16>,
    pub(crate) options_id: i32,
    /// The run limit that the task registers.
    pub(crate) run_limit: Option<RegisteredRunLimit>,
}

/// The due time and the deadline of one item.
pub(crate) struct ResolvedTiming {
    pub(crate) due_at: DateTime<Utc>,
    pub(crate) is_delayed: bool,
    pub(crate) deadline: Option<DateTime<Utc>>,
    pub(crate) deadline_scope: Option<i16>,
}

/// The registration and the queue of one item, before its route is known.
pub(crate) struct PrelimTaskBinding {
    pub(crate) task_name_id: i32,
    pub(crate) options_id: i32,
    pub(crate) effective_queue_id: i16,
    pub(crate) execution_mode: i16,
    pub(crate) run_limit_id: Option<i32>,
    pub(crate) run_limit_name: Option<String>,
    pub(crate) limit_key_digest: Option<Uuid>,
}

/// Everything that the inserts of one item need from the registrations.
pub(crate) struct ResolvedItem {
    pub(crate) index: usize,
    pub(crate) due_at: DateTime<Utc>,
    pub(crate) is_delayed: bool,
    pub(crate) deadline: Option<DateTime<Utc>>,
    pub(crate) deadline_scope: Option<i16>,
    pub(crate) task_name_id: i32,
    pub(crate) options_id: i32,
    pub(crate) route_id: i32,
    pub(crate) run_limit_id: Option<i32>,
    pub(crate) run_limit_name: Option<String>,
    pub(crate) limit_key_digest: Option<Uuid>,
}

/// The `(queue, execution mode)` pairs whose claim routes the items need.
pub(crate) type RoutePairs = BTreeSet<(i16, i16)>;

/// The items that a period retention class holds: three lists of one length.
pub(crate) struct PeriodRequests {
    pub(crate) indexes: Vec<i32>,
    pub(crate) classes: Vec<i16>,
    pub(crate) ids: Vec<Uuid>,
}

/// The stored value limit of the cluster, clamped to the stored value maximum.
///
/// Errors: [`SendTaskError::ClusterSettingsNotRegistered`] when the cluster
/// has no settings row.
pub(crate) fn stored_limit_of(stored_value_limit: Option<i64>) -> Result<usize, SendTaskError> {
    let Some(limit) = stored_value_limit else {
        return Err(SendTaskError::ClusterSettingsNotRegistered);
    };
    Ok(usize::try_from(limit)
        .unwrap_or(STORED_VALUE_MAXIMUM)
        .min(STORED_VALUE_MAXIMUM))
}

/// Checks the stored size, the combined stored size and the clock skew of the
/// item `idx`. `total_stored_bytes` is the size of the items before it and
/// grows by the size of this one.
///
/// Errors: [`SendTaskError::ValueOverRegisteredLimit`],
/// [`SendTaskError::BatchTooLarge`], [`SendTaskError::ClientClockSkewTooLarge`]
/// or a malformed run id.
fn check_item(
    idx: usize,
    item: &PreparedTaskSend,
    total_stored_bytes: &mut usize,
    mode: SendMode,
    db_now: CallClock,
    stored_limit: usize,
) -> Result<(), SendTaskError> {
    if item.encoded_input.len() > stored_limit {
        return Err(SendTaskError::ValueOverRegisteredLimit {
            item_index: idx,
            actual_bytes: item.encoded_input.len(),
            limit_bytes: stored_limit,
        });
    }
    *total_stored_bytes = total_stored_bytes.saturating_add(item.stored_bytes());
    if *total_stored_bytes > stored_limit {
        return Err(SendTaskError::BatchTooLarge {
            total_bytes: *total_stored_bytes,
            limit_bytes: stored_limit,
        });
    }

    let Some(id_time) = uuid7_birth_at(item.task_run_id) else {
        return Err(SendValidationError::InvalidTaskRunId {
            id: item.task_run_id,
        }
        .into());
    };
    if mode == SendMode::Fresh {
        db_now
            .check_id_time(id_time)
            .map_err(
                |IdTimeTooFar { from }| SendTaskError::ClientClockSkewTooLarge {
                    item_index: idx,
                    task_run_id: item.task_run_id,
                    id_time,
                    db_now: from,
                },
            )?;
    }

    Ok(())
}

/// Checks the stored size and the clock skew of every item: what a held send
/// checks before it writes. Pure.
///
/// Errors: as [`check_item`], for the first item that fails.
pub(crate) fn check_sizes_and_skew(
    items: &[PreparedTaskSend],
    mode: SendMode,
    db_now: CallClock,
    stored_limit: usize,
) -> Result<(), SendTaskError> {
    let mut total_stored_bytes: usize = 0;
    for (idx, item) in items.iter().enumerate() {
        check_item(
            idx,
            item,
            &mut total_stored_bytes,
            mode,
            db_now,
            stored_limit,
        )?;
    }
    Ok(())
}

/// The due time and the deadline of each item, after the size, clock skew,
/// due time and deadline checks. A due time and a delay count from the time of
/// the call ([`CallClock::counts_from`]), which can be long after the start of
/// its transaction. Pure.
///
/// Errors: the [`SendTaskError`] of the first item that fails a check.
#[expect(
    clippy::too_many_lines,
    reason = "one step moved whole from the send transaction"
)]
pub(crate) fn resolve_item_timings(
    items: &[PreparedTaskSend],
    mode: SendMode,
    db_now: CallClock,
    stored_limit: usize,
) -> Result<Vec<ResolvedTiming>, SendTaskError> {
    let called_at = db_now.counts_from();
    let mut total_stored_bytes: usize = 0;
    let mut resolved_times: Vec<ResolvedTiming> = Vec::with_capacity(items.len());

    for (idx, item) in items.iter().enumerate() {
        check_item(
            idx,
            item,
            &mut total_stored_bytes,
            mode,
            db_now,
            stored_limit,
        )?;

        let due_at = match item.due {
            TaskSendDue::Immediate => called_at,
            TaskSendDue::At(at) => at,
            TaskSendDue::AfterDelay(delay) => {
                let delta = ChronoDuration::from_std(delay).map_err(|_| {
                    SendValidationError::DueTimeOverMaximum {
                        delay_secs: delay.as_secs(),
                    }
                })?;
                match called_at.checked_add_signed(delta) {
                    Some(ts) => ts,
                    None => {
                        return Err(SendValidationError::DueTimeOverMaximum {
                            delay_secs: delay.as_secs(),
                        }
                        .into());
                    }
                }
            }
        };
        if !every_client_reads(due_at) {
            return Err(SendTaskError::DueTimeOverMaximum {
                item_index: idx,
                due_at,
                latest: latest_readable_time(),
            });
        }
        let is_delayed = due_at > called_at;

        let (resolved_deadline, deadline_scope) = match item.deadline {
            None => (None, None),
            Some(TaskSendDeadline::At { instant, scope }) => {
                if instant <= due_at {
                    return Err(SendTaskError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: instant,
                    });
                }
                (Some(instant), Some(scope.to_db_code()))
            }
            Some(TaskSendDeadline::AfterDue { duration, scope }) => {
                if duration.is_zero() {
                    return Err(SendTaskError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: due_at,
                    });
                }
                let delta = ChronoDuration::from_std(duration)
                    .map_err(|_| SendValidationError::DeadlineNotAfterDueTime)?;
                let Some(instant) = due_at.checked_add_signed(delta) else {
                    return Err(SendValidationError::DeadlineNotAfterDueTime.into());
                };
                if instant <= due_at {
                    return Err(SendTaskError::DeadlineNotAfterDueTime {
                        item_index: idx,
                        due_at,
                        deadline: instant,
                    });
                }
                (Some(instant), Some(scope.to_db_code()))
            }
        };

        if let Some(deadline) = resolved_deadline.filter(|deadline| !every_client_reads(*deadline))
        {
            return Err(SendTaskError::DeadlineOverMaximum {
                item_index: idx,
                deadline,
                latest: latest_readable_time(),
            });
        }

        resolved_times.push(ResolvedTiming {
            due_at,
            is_delayed,
            deadline: resolved_deadline,
            deadline_scope,
        });
    }

    Ok(resolved_times)
}

/// The items of a period retention class, with their classes and ids, and the
/// failure of an item whose class is not a task class.
///
/// Errors: [`SendTaskError::RetentionClassNotRegistered`].
pub(crate) fn period_requests(
    items: &[PreparedTaskSend],
    class_kinds: &HashMap<i16, (i16, i16)>,
) -> Result<PeriodRequests, SendTaskError> {
    let mut period_indexes: Vec<i32> = Vec::new();
    let mut period_classes: Vec<i16> = Vec::new();
    let mut period_ids: Vec<Uuid> = Vec::new();
    for (idx, item) in items.iter().enumerate() {
        match class_kinds.get(&item.retention_class_id).copied() {
            Some((1, 1)) => {
                period_indexes.push(item_index_i32(idx));
                period_classes.push(item.retention_class_id);
                period_ids.push(item.task_run_id);
            }
            Some((1, 2)) => {
                // A forever class has no range: `refuse_unopened_classes` checks it.
            }
            _ => {
                return Err(SendTaskError::RetentionClassNotRegistered {
                    item_index: idx,
                    retention_class_id: item.retention_class_id,
                });
            }
        }
    }

    Ok(PeriodRequests {
        indexes: period_indexes,
        classes: period_classes,
        ids: period_ids,
    })
}

/// The forever classes of `class_kinds`. Pure.
pub(crate) fn forever_classes(class_kinds: &HashMap<i16, (i16, i16)>) -> BTreeSet<i16> {
    class_kinds
        .iter()
        .filter(|(_class, kind)| **kind == (1, 2))
        .map(|(class, _kind)| *class)
        .collect()
}

/// Refuses the first item whose class is in `unopened`, the forever classes
/// whose partitions do not exist yet. A forever class has no range, so the
/// refusal names none: the next coverage pass opens the class. Pure.
///
/// Errors: [`SendTaskError::IdRangeNotOpen`].
pub(crate) fn refuse_unopened_classes(
    items: &[PreparedTaskSend],
    unopened: &BTreeSet<i16>,
) -> Result<(), SendTaskError> {
    let refused = items
        .iter()
        .enumerate()
        .find(|(_index, item)| unopened.contains(&item.retention_class_id));
    match refused {
        Some((item_index, item)) => Err(SendTaskError::IdRangeNotOpen {
            item_index,
            retention_class_id: item.retention_class_id,
            range_id: None,
        }),
        None => Ok(()),
    }
}

/// The failure of the first item whose period range is not open.
///
/// The admission is asked about the ranges of the items only, so a refused
/// range belongs to an item. When none does, the answer breaks its contract
/// and no item is named: the failure is a shape error of the admission
/// statement, never the first item.
pub(crate) fn range_not_open(
    items: &[PreparedTaskSend],
    item_range_ids: &HashMap<usize, i32>,
    not_open_set: &BTreeSet<i32>,
) -> SendTaskError {
    let failing = (0..items.len()).find(|idx| {
        item_range_ids
            .get(idx)
            .is_some_and(|rid| not_open_set.contains(rid))
    });
    match failing {
        Some(failing_idx) => SendTaskError::IdRangeNotOpen {
            item_index: failing_idx,
            retention_class_id: items[failing_idx].retention_class_id,
            range_id: item_range_ids.get(&failing_idx).copied(),
        },
        None => SendTaskError::Broker(BrokerError::RowDecode(RowDecodeError::Shape {
            statement: ADMIT_ID_RANGES.name(),
            reason: format!(
                "the admission refused ranges {not_open_set:?} and no item of the batch holds one"
            ),
        })),
    }
}

/// The registration of each item, and the `(queue, execution mode)` pairs
/// whose routes the items need.
///
/// Errors: the [`SendTaskError`] of the first item whose task or queue is not
/// registered or whose run limit differs from the registered one.
pub(crate) fn bind_registrations(
    items: &[PreparedTaskSend],
    task_map: &HashMap<String, RegisteredTaskMeta>,
    queue_by_name: &HashMap<String, i16>,
) -> Result<(Vec<PrelimTaskBinding>, RoutePairs), SendTaskError> {
    let mut needed_route_pairs: BTreeSet<(i16, i16)> = BTreeSet::new();
    let mut prelim: Vec<PrelimTaskBinding> = Vec::with_capacity(items.len());

    for (idx, item) in items.iter().enumerate() {
        let Some(meta) = task_map.get(&item.task_name) else {
            return Err(SendTaskError::TaskNotRegistered {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        };
        if meta.kind != 1 {
            return Err(SendTaskError::TaskNotQueued {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        }
        let (Some(default_queue_id), Some(execution_mode)) = (meta.queue_id, meta.execution_mode)
        else {
            return Err(SendTaskError::TaskNotQueued {
                item_index: idx,
                task_name: item.task_name.clone(),
            });
        };

        // Verify caller's declared run limit against registered task row.
        let (resolved_limit_id, resolved_limit_name, resolved_limit_key) =
            match (&item.declared_run_limit, &meta.run_limit) {
                (None, None) => (None, None, None),
                (Some(decl), Some(registered))
                    if decl.binds(&registered.limit_name, &registered.keying) =>
                {
                    (
                        Some(registered.run_limit_id),
                        Some(registered.limit_name.clone()),
                        Some(decl.limit_key_digest),
                    )
                }
                _ => {
                    return Err(SendTaskError::RunLimitOfDefinitionDiffers {
                        item_index: idx,
                        task_name: item.task_name.clone(),
                    });
                }
            };

        let effective_queue_id = match &item.queue_override {
            None => default_queue_id,
            Some(qname) => match queue_by_name.get(qname).copied() {
                Some(qid) => qid,
                None => {
                    return Err(SendTaskError::QueueNotRegistered {
                        item_index: idx,
                        queue_name: qname.clone(),
                    });
                }
            },
        };
        needed_route_pairs.insert((effective_queue_id, execution_mode));
        prelim.push(PrelimTaskBinding {
            task_name_id: meta.task_name_id,
            options_id: meta.options_id,
            effective_queue_id,
            execution_mode,
            run_limit_id: resolved_limit_id,
            run_limit_name: resolved_limit_name,
            limit_key_digest: resolved_limit_key,
        });
    }

    Ok((prelim, needed_route_pairs))
}

/// The inserts' facts of each item, once the routes are known.
///
/// Errors: [`SendTaskError::QueueNotServedForTaskMode`] for an item whose queue
/// has no route for its execution mode.
pub(crate) fn bind_routes(
    items: &[PreparedTaskSend],
    resolved_times: Vec<ResolvedTiming>,
    prelim: Vec<PrelimTaskBinding>,
    route_map: &HashMap<(i16, i16), i32>,
) -> Result<Vec<ResolvedItem>, SendTaskError> {
    let mut resolved: Vec<ResolvedItem> = Vec::with_capacity(items.len());
    for (idx, (timing, meta)) in resolved_times.into_iter().zip(prelim).enumerate() {
        let Some(route_id) = route_map
            .get(&(meta.effective_queue_id, meta.execution_mode))
            .copied()
        else {
            return Err(SendTaskError::QueueNotServedForTaskMode {
                item_index: idx,
                task_name: items[idx].task_name.clone(),
                queue_id: meta.effective_queue_id,
                execution_mode: meta.execution_mode,
            });
        };
        resolved.push(ResolvedItem {
            index: idx,
            due_at: timing.due_at,
            is_delayed: timing.is_delayed,
            deadline: timing.deadline,
            deadline_scope: timing.deadline_scope,
            task_name_id: meta.task_name_id,
            options_id: meta.options_id,
            route_id,
            run_limit_id: meta.run_limit_id,
            run_limit_name: meta.run_limit_name,
            limit_key_digest: meta.limit_key_digest,
        });
    }

    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::enqueue::{
        prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, RunLimitKeying, TaskSendItem,
    };
    use crate::workflow_engine::limit_keying::RegisteredRunLimit;

    fn registration(key_field: &str) -> RegisteredTaskMeta {
        RegisteredTaskMeta {
            task_name_id: 1,
            kind: 1,
            queue_id: Some(1),
            execution_mode: Some(1),
            options_id: 1,
            run_limit: Some(RegisteredRunLimit {
                run_limit_id: 7,
                limit_name: "per_tenant".to_owned(),
                keying: RunLimitKeying::InputField {
                    key_field: key_field.to_owned(),
                },
            }),
        }
    }

    fn bind_one(declared_key_field: &str) -> Result<Vec<PrelimTaskBinding>, SendTaskError> {
        let mut item = TaskSendItem::new("t.keyed", 1, b"{}".to_vec());
        item.declared_run_limit = Some(DeclaredRunLimitBinding::input_field(
            "per_tenant",
            declared_key_field,
            br#""acme""#,
        ));
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let mut task_map = HashMap::new();
        task_map.insert("t.keyed".to_owned(), registration("tenant"));
        bind_registrations(&[prepared], &task_map, &HashMap::new()).map(|(prelim, _)| prelim)
    }

    #[test]
    fn a_task_send_keys_by_the_key_field_that_the_registered_limit_stores() {
        let bound = bind_one("tenant").expect("the matching key field");
        assert_eq!(bound.len(), 1);
        let declared = DeclaredRunLimitBinding::input_field("per_tenant", "tenant", br#""acme""#);
        assert_eq!(bound[0].limit_key_digest, Some(declared.limit_key_digest));
        let Err(SendTaskError::RunLimitOfDefinitionDiffers { task_name, .. }) = bind_one("other")
        else {
            panic!("another key field must not bind");
        };
        assert_eq!(task_name, "t.keyed");
    }
    fn prepared_in_class(class: i16) -> PreparedTaskSend {
        let item = TaskSendItem::new("t.plain", class, b"{}".to_vec());
        prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare")
    }

    /// The refusal names the first item whose own range is closed, with that
    /// item's class and range.
    #[test]
    fn a_closed_range_is_the_refusal_of_the_item_that_holds_it() {
        let items = [
            prepared_in_class(1),
            prepared_in_class(2),
            prepared_in_class(3),
        ];
        let ranges: HashMap<usize, i32> = HashMap::from([(0, 10), (1, 11), (2, 12)]);
        let closed: BTreeSet<i32> = BTreeSet::from([12]);
        let refused = range_not_open(&items, &ranges, &closed);
        assert!(
            matches!(
                refused,
                SendTaskError::IdRangeNotOpen {
                    item_index: 2,
                    retention_class_id: 3,
                    range_id: Some(12)
                }
            ),
            "{refused:?}"
        );
    }

    /// A refused range that no item holds is a shape error of the admission
    /// statement. It names no item: the first item did not fail.
    #[test]
    fn a_closed_range_that_no_item_holds_is_a_shape_error_and_names_no_item() {
        let items = [prepared_in_class(1), prepared_in_class(2)];
        let ranges: HashMap<usize, i32> = HashMap::from([(0, 10), (1, 11)]);
        let closed: BTreeSet<i32> = BTreeSet::from([99]);
        let refused = range_not_open(&items, &ranges, &closed);
        assert!(
            matches!(
                refused,
                SendTaskError::Broker(BrokerError::RowDecode(RowDecodeError::Shape { .. }))
            ),
            "{refused:?}"
        );
    }
}
