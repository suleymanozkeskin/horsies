//! The lineage of a run frame on the wire: the rerun epoch of the task run,
//! what made it, and what made the top of its lineage.
//!
//! ```text
//! "lineage": {
//!   "rerun_epoch": null | 1..=2147483647,
//!   "origin": ORIGIN,
//!   "root_origin": null | ORIGIN        // null: the top is no longer stored
//! }
//! ORIGIN = {"kind": "sent_by_caller"}
//!        | {"kind": "scheduled_fire", "schedule": text, "fire_time": RFC 3339}
//!        | {"kind": "sent_by_run", "run": uuid, "run_kind": "task"|"workflow", "step": null | 0..}
//!        | {"kind": "rerun_of", "source": uuid, "source_kind": "task"|"workflow"}
//!        | {"kind": "end_hook_of", "run": uuid, "run_kind": "task"|"workflow", "step": null | 0..}
//! ```

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde::Serialize;
use uuid::Uuid;

use super::metadata::{time_text, Fields, MalformedFrame};
use crate::core::task::{AttemptLineage, AttemptOrigin, RerunEpoch, RootOrigin};
use crate::refusal::{RunId, TaskRunId, WorkflowRunId};

/// The most characters of the schedule name that an origin carries: the bound
/// of a stored schedule name.
const SCHEDULE_NAME_CHARS: usize = 255;

#[derive(Serialize)]
pub(super) struct LineageWire<'a> {
    rerun_epoch: Option<u32>,
    origin: OriginWire<'a>,
    root_origin: Option<OriginWire<'a>>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum OriginWire<'a> {
    SentByCaller,
    ScheduledFire {
        schedule: &'a str,
        fire_time: String,
    },
    SentByRun {
        run: Uuid,
        run_kind: &'static str,
        step: Option<i32>,
    },
    RerunOf {
        source: Uuid,
        source_kind: &'static str,
    },
    EndHookOf {
        run: Uuid,
        run_kind: &'static str,
        step: Option<i32>,
    },
}

const fn kind_text(run: RunId) -> &'static str {
    match run {
        RunId::Task(_) => "task",
        RunId::Workflow(_) => "workflow",
    }
}

fn origin_wire(origin: &AttemptOrigin) -> OriginWire<'_> {
    match origin {
        AttemptOrigin::SentByCaller => OriginWire::SentByCaller,
        AttemptOrigin::ScheduledFire {
            schedule,
            fire_time,
        } => OriginWire::ScheduledFire {
            schedule,
            fire_time: time_text(fire_time),
        },
        AttemptOrigin::SentByRun { run, step } => OriginWire::SentByRun {
            run: run.uuid(),
            run_kind: kind_text(*run),
            step: *step,
        },
        AttemptOrigin::RerunOf { source } => OriginWire::RerunOf {
            source: source.uuid(),
            source_kind: kind_text(*source),
        },
        AttemptOrigin::EndHookOf { run, step } => OriginWire::EndHookOf {
            run: run.uuid(),
            run_kind: kind_text(*run),
            step: *step,
        },
    }
}

/// The wire form of `lineage`. Pure.
pub(super) fn lineage_wire(lineage: &AttemptLineage) -> LineageWire<'_> {
    LineageWire {
        rerun_epoch: match lineage.rerun_epoch() {
            RerunEpoch::NotARerun => None,
            RerunEpoch::Rerun(epoch) => Some(epoch.get()),
        },
        origin: origin_wire(lineage.origin()),
        root_origin: match lineage.root_origin() {
            RootOrigin::Known(origin) => Some(origin_wire(origin)),
            RootOrigin::NoLongerStored => None,
        },
    }
}

fn decode_run(fields: &Fields<'_>, id: &str, kind: &str) -> Result<RunId, MalformedFrame> {
    let uuid = fields.task_id(id)?;
    match fields.text(kind)? {
        "task" => Ok(RunId::Task(TaskRunId::new(uuid))),
        "workflow" => Ok(RunId::Workflow(WorkflowRunId::new(uuid))),
        _ => Err(fields.broken_rule(kind, "is neither task nor workflow")),
    }
}

fn optional_step(fields: &Fields<'_>) -> Result<Option<i32>, MalformedFrame> {
    match fields.is_null("step")? {
        true => Ok(None),
        false => fields.non_negative_i32("step").map(Some),
    }
}

fn decode_origin(origin: &Fields<'_>) -> Result<AttemptOrigin, MalformedFrame> {
    match origin.kind()? {
        "sent_by_caller" => {
            origin.only(&["kind"])?;
            Ok(AttemptOrigin::SentByCaller)
        }
        "scheduled_fire" => {
            origin.only(&["kind", "schedule", "fire_time"])?;
            let schedule = origin.bounded_text::<SCHEDULE_NAME_CHARS>("schedule")?;
            Ok(AttemptOrigin::ScheduledFire {
                schedule: schedule.as_str().to_owned(),
                fire_time: origin.time("fire_time")?,
            })
        }
        "sent_by_run" => {
            origin.only(&["kind", "run", "run_kind", "step"])?;
            Ok(AttemptOrigin::SentByRun {
                run: decode_run(origin, "run", "run_kind")?,
                step: optional_step(origin)?,
            })
        }
        "rerun_of" => {
            origin.only(&["kind", "source", "source_kind"])?;
            Ok(AttemptOrigin::RerunOf {
                source: decode_run(origin, "source", "source_kind")?,
            })
        }
        "end_hook_of" => {
            origin.only(&["kind", "run", "run_kind", "step"])?;
            Ok(AttemptOrigin::EndHookOf {
                run: decode_run(origin, "run", "run_kind")?,
                step: optional_step(origin)?,
            })
        }
        other => Err(origin.unknown_kind(other)),
    }
}

/// The lineage in the member `lineage` of a run frame.
///
/// Errors: [`MalformedFrame`] for a missing, mistyped or unknown member, an
/// unknown kind of origin and a rerun epoch outside 1 to `i32::MAX`.
pub(super) fn decode_lineage(frame: &Fields<'_>) -> Result<AttemptLineage, MalformedFrame> {
    let lineage = frame.object("lineage")?;
    lineage.only(&["rerun_epoch", "origin", "root_origin"])?;
    let rerun_epoch = match lineage.optional_positive_i32("rerun_epoch")? {
        None => RerunEpoch::NotARerun,
        Some(epoch) => {
            RerunEpoch::of_stored(Some(epoch)).map_err(|_| lineage.out_of_bounds("rerun_epoch"))?
        }
    };
    let root_origin = match lineage.optional_object("root_origin")? {
        None => RootOrigin::NoLongerStored,
        Some(root) => RootOrigin::Known(decode_origin(&root)?),
    };
    Ok(AttemptLineage::new(
        rerun_epoch,
        decode_origin(&lineage.object("origin")?)?,
        root_origin,
    ))
}
