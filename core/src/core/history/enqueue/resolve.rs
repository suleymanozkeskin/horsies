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

use crate::broker::enqueue_task::{SendMode, SendTaskError};
use crate::core::defaults::{MAX_CLIENT_CLOCK_SKEW_SECS, STORED_VALUE_MAXIMUM};
use crate::core::history::enqueue::{
    PreparedTaskSend, SendValidationError, TaskSendDeadline, TaskSendDue,
};
use crate::core::history::identity::uuid7::uuid7_birth_at;

/// The registration of a task name, as `horsies_task_names` holds it.
pub(crate) struct RegisteredTaskMeta {
    pub(crate) task_name_id: i32,
    pub(crate) kind: i16,
    pub(crate) queue_id: Option<i16>,
    pub(crate) execution_mode: Option<i16>,
    pub(crate) options_id: i32,
    pub(crate) run_limit_id: Option<i32>,
    pub(crate) run_limit_scope: Option<i16>,
    pub(crate) run_limit_name: Option<String>,
    pub(crate) run_limit_key_field: Option<String>,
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
        .unwrap_or(STORED_VALUE_MAXIMUM as usize)
        .min(STORED_VALUE_MAXIMUM as usize))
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
    db_now: DateTime<Utc>,
    stored_limit: usize,
) -> Result<(), SendTaskError> {
    let max_skew = ChronoDuration::seconds(MAX_CLIENT_CLOCK_SKEW_SECS as i64);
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
        let diff = if id_time >= db_now {
            id_time - db_now
        } else {
            db_now - id_time
        };
        if diff > max_skew {
            return Err(SendTaskError::ClientClockSkewTooLarge {
                item_index: idx,
                task_run_id: item.task_run_id,
                id_time,
                db_now,
            });
        }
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
    db_now: DateTime<Utc>,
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
/// due time and deadline checks. Pure.
///
/// Errors: the [`SendTaskError`] of the first item that fails a check.
#[expect(
    clippy::too_many_lines,
    reason = "one step moved whole from the send transaction"
)]
pub(crate) fn resolve_item_timings(
    items: &[PreparedTaskSend],
    mode: SendMode,
    db_now: DateTime<Utc>,
    stored_limit: usize,
) -> Result<Vec<ResolvedTiming>, SendTaskError> {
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
            TaskSendDue::Immediate => db_now,
            TaskSendDue::At(at) => at,
            TaskSendDue::AfterDelay(delay) => {
                let delta = ChronoDuration::from_std(delay).map_err(|_| {
                    SendValidationError::DueTimeOverMaximum {
                        delay_secs: delay.as_secs(),
                    }
                })?;
                match db_now.checked_add_signed(delta) {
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
        let is_delayed = due_at > db_now;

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
                period_indexes.push(i32::try_from(idx).unwrap_or(0));
                period_classes.push(item.retention_class_id);
                period_ids.push(item.task_run_id);
            }
            Some((1, 2)) => {
                // Forever class: single permanent leaf, always open.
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

/// The failure of the first item whose period range is not open.
pub(crate) fn range_not_open(
    items: &[PreparedTaskSend],
    item_range_ids: &HashMap<usize, i32>,
    not_open_set: &BTreeSet<i32>,
) -> SendTaskError {
    let failing_idx = (0..items.len())
        .find(|idx| {
            item_range_ids
                .get(idx)
                .is_some_and(|rid| not_open_set.contains(rid))
        })
        .unwrap_or(0);
    let failing_rid = item_range_ids.get(&failing_idx).copied();
    SendTaskError::IdRangeNotOpen {
        item_index: failing_idx,
        retention_class_id: items[failing_idx].retention_class_id,
        range_id: failing_rid,
    }
}

/// The registration of each item, and the `(queue, execution mode)` pairs
/// whose routes the items need.
///
/// Errors: the [`SendTaskError`] of the first item whose task or queue is not
/// registered or whose run limit differs from the registered one.
/// The bound run limit: its registry id, its name and its key digest.
type BoundRunLimit = (Option<i32>, Option<String>, Option<Uuid>);

/// The run limit id, name and key digest of `item` when it matches the limit that `meta` registers.
///
/// Errors: [`SendTaskError::RunLimitOfDefinitionDiffers`] for a missing, extra or different limit.
fn bound_run_limit(
    index: usize,
    item: &PreparedTaskSend,
    meta: &RegisteredTaskMeta,
) -> Result<BoundRunLimit, SendTaskError> {
    match (
        &item.declared_run_limit,
        meta.run_limit_id,
        meta.run_limit_scope,
        &meta.run_limit_name,
    ) {
        (None, None, None, None) => Ok((None, None, None)),
        (Some(decl), Some(reg_id), Some(reg_scope), Some(reg_name))
            if decl.limit_name == *reg_name
                && decl.scope.as_i16() == reg_scope
                && decl.key_field == meta.run_limit_key_field =>
        {
            Ok((
                Some(reg_id),
                Some(reg_name.clone()),
                Some(decl.limit_key_digest),
            ))
        }
        _ => Err(SendTaskError::RunLimitOfDefinitionDiffers {
            item_index: index,
            task_name: item.task_name.clone(),
        }),
    }
}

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

        let (resolved_limit_id, resolved_limit_name, resolved_limit_key) =
            bound_run_limit(idx, item, meta)?;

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
    use crate::core::history::enqueue::{
        prepare_task_send, DeclaredRunLimit, PrepareSendConfig, TaskSendItem,
    };

    fn registration(key_field: Option<&str>) -> RegisteredTaskMeta {
        RegisteredTaskMeta {
            task_name_id: 1,
            kind: 1,
            queue_id: Some(1),
            execution_mode: Some(1),
            options_id: 1,
            run_limit_id: Some(7),
            run_limit_scope: Some(2),
            run_limit_name: Some("per_tenant".to_owned()),
            run_limit_key_field: key_field.map(str::to_owned),
        }
    }

    fn bind_one(
        declared_key_field: Option<String>,
    ) -> Result<Vec<PrelimTaskBinding>, SendTaskError> {
        let mut item = TaskSendItem::new("t.keyed", 1, b"{}".to_vec());
        let mut limit = DeclaredRunLimit::input_field("per_tenant", "tenant", br#""acme""#);
        limit.key_field = declared_key_field;
        item.declared_run_limit = Some(limit);
        let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
        let mut task_map = HashMap::new();
        task_map.insert("t.keyed".to_owned(), registration(Some("tenant")));
        bind_registrations(&[prepared], &task_map, &HashMap::new()).map(|(prelim, _)| prelim)
    }

    #[test]
    fn a_task_send_keys_by_the_key_field_that_the_registered_limit_stores() {
        let bound = bind_one(Some("tenant".to_owned())).expect("the matching key field");
        assert_eq!(bound.len(), 1);
        let declared = DeclaredRunLimit::input_field("per_tenant", "tenant", br#""acme""#);
        assert_eq!(bound[0].limit_key_digest, Some(declared.limit_key_digest));
        let Err(SendTaskError::RunLimitOfDefinitionDiffers { task_name, .. }) =
            bind_one(Some("other".to_owned()))
        else {
            panic!("another key field must not bind");
        };
        assert_eq!(task_name, "t.keyed");
    }
}
