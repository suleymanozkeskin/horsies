//! Renders `src/_catalog/defaults.ts`: configuration defaults from
//! `CLIENT_DEFAULTS` and wire/value/protocol bounds published by
//! `perennial-core`.

use std::time::Duration;

use perennial_core::check::{
    BODY_SCAN_DEPTH_MAXIMUM, BODY_SCAN_SOURCE_MAXIMUM_BYTES, CHECK_PROBLEM_LIST_MAXIMUM,
    CHECK_TEXT_MAXIMUM_BYTES, CHILD_NESTING_WALK_DEPTH_MAXIMUM,
};
use perennial_core::client::CLIENT_DEFAULTS;
use perennial_core::events::EVENT_CONTRACT_VERSION;
use perennial_core::frame_protocol::PROTOCOL_VERSION;
use perennial_core::host::{
    BATCH_ITEM_MAXIMUM, GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM, GRAPH_BLUEPRINT_DATA_VERSION,
    GRAPH_JOIN_TREE_MAX_DEPTH, GRAPH_JOIN_TREE_MAX_NODES,
};
use perennial_core::operations::wire::context::CONTEXT_WIRE_META_MAXIMUM;
use perennial_core::operations::wire::WIRE_META_MAXIMUM;
use perennial_core::testing::wire::TEST_WIRE_META_MAXIMUM;
use perennial_core::testing::{
    DEFAULT_WAKE_UP_CRASH_LIMIT, RUN_UNTIL_IDLE_ITEMS_MAXIMUM, RUN_UNTIL_IDLE_ITEMS_MINIMUM,
};
use perennial_core::values::{
    GIVE_UP_AFTER_MAXIMUM_MICROSECONDS, KEY_TEXT_PLAIN_MAXIMUM, MATCH_KEY_PLAIN_MAXIMUM,
    MAX_VALUE_JSON_DEPTH, OUTPUT_CHUNK_BYTES_MAXIMUM, RECORDED_VALUE_MAXIMUM, STORED_VALUE_MAXIMUM,
};

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{bigint_literal, integer_literal, is_safe_integer, module_text};

/// The stem of the generated defaults module.
pub const DEFAULTS_MODULE: &str = "defaults";

/// The generated `defaults.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(DEFAULTS_MODULE, render_defaults_module())]
}

/// Format an integer as a TypeScript number literal when it fits in the safe
/// integer range, else as a `bigint` literal.
fn int_lit(value: i128) -> String {
    match is_safe_integer(value) {
        true => integer_literal(value),
        false => bigint_literal(value),
    }
}

/// Whole seconds of a `Duration`, asserting no sub-second remainder.
fn whole_seconds(name: &str, span: Duration) -> String {
    assert_eq!(
        span.subsec_nanos(),
        0,
        "default duration {name} has sub-second nanoseconds"
    );
    int_lit(i128::from(span.as_secs()))
}

fn int_const(name: &str, value: i128) -> String {
    format!("export const {name} = {};", int_lit(value))
}

fn seconds_const(name: &str, span: Duration) -> String {
    format!("export const {name} = {};", whole_seconds(name, span))
}

/// Render the structured `CLIENT_DEFAULTS` `as const` object.
fn client_defaults_object() -> String {
    let d = CLIENT_DEFAULTS;
    format!(
        "export const CLIENT_DEFAULTS = {{\n\
         \x20 database: {{\n\
         \x20   poolSize: {pool_size},\n\
         \x20   acquireTimeoutSeconds: {acquire_timeout},\n\
         \x20   recycleAfterSeconds: {recycle_after},\n\
         \x20   closeIdleAfterSeconds: {close_idle_after},\n\
         \x20   tcpUserTimeoutSeconds: {tcp_user_timeout},\n\
         \x20 }},\n\
         \x20 cluster: {{\n\
         \x20   storedValueLimitBytes: {stored_value_limit},\n\
         \x20   repeatRecordsSeconds: {repeat_records},\n\
         \x20   workerSnapshotsSeconds: {worker_snapshots},\n\
         \x20   incidentRecordsSeconds: {incident_records},\n\
         \x20   batchesAtOnce: {batches_at_once},\n\
         \x20   lockEntriesForOtherApps: {lock_entries},\n\
         \x20 }},\n\
         \x20 workflowPolicy: {{\n\
         \x20   wakeUpTimeLimitSeconds: {wake_up_time_limit},\n\
         \x20   wakeUpTimeSliceSeconds: {wake_up_time_slice},\n\
         \x20   lingerSeconds: {linger},\n\
         \x20 }},\n\
         \x20 worker: {{\n\
         \x20   claimLeaseSeconds: {claim_lease},\n\
         \x20   beatIntervalSeconds: {beat_interval},\n\
         \x20   selfStopAfterSeconds: {self_stop_after},\n\
         \x20   livenessMarginSeconds: {liveness_margin},\n\
         \x20   shutdownWaitLimitSeconds: {shutdown_wait_limit},\n\
         \x20 }},\n\
         \x20 scheduler: {{\n\
         \x20   checkIntervalSeconds: {check_interval},\n\
         \x20 }},\n\
         \x20 workflow: {{\n\
         \x20   maxStepsPerSegment: {max_steps_per_segment},\n\
         \x20 }},\n\
         \x20 queue: {{\n\
         \x20   priority: {queue_priority},\n\
         \x20 }},\n\
         }} as const;",
        pool_size = int_lit(i128::from(d.database.pool_size)),
        acquire_timeout = whole_seconds("database.acquire_timeout", d.database.acquire_timeout),
        recycle_after = whole_seconds("database.recycle_after", d.database.recycle_after),
        close_idle_after = whole_seconds("database.close_idle_after", d.database.close_idle_after),
        tcp_user_timeout = whole_seconds("database.tcp_user_timeout", d.database.tcp_user_timeout),
        stored_value_limit = int_lit(i128::from(d.cluster.stored_value_limit_bytes)),
        repeat_records = whole_seconds("cluster.repeat_records", d.cluster.repeat_records),
        worker_snapshots = whole_seconds("cluster.worker_snapshots", d.cluster.worker_snapshots),
        incident_records = whole_seconds("cluster.incident_records", d.cluster.incident_records),
        batches_at_once = int_lit(i128::from(d.cluster.batches_at_once)),
        lock_entries = int_lit(i128::from(d.cluster.lock_entries_for_other_apps)),
        wake_up_time_limit = whole_seconds(
            "workflow_policy.wake_up_time_limit",
            d.workflow_policy.wake_up_time_limit,
        ),
        wake_up_time_slice = whole_seconds(
            "workflow_policy.wake_up_time_slice",
            d.workflow_policy.wake_up_time_slice,
        ),
        linger = whole_seconds("workflow_policy.linger", d.workflow_policy.linger),
        claim_lease = whole_seconds("worker.claim_lease", d.worker.claim_lease),
        beat_interval = whole_seconds("worker.beat_interval", d.worker.beat_interval),
        self_stop_after = whole_seconds("worker.self_stop_after", d.worker.self_stop_after),
        liveness_margin = whole_seconds("worker.liveness_margin", d.worker.liveness_margin),
        shutdown_wait_limit =
            whole_seconds("worker.shutdown_wait_limit", d.worker.shutdown_wait_limit,),
        check_interval = whole_seconds("scheduler.check_interval", d.scheduler.check_interval),
        max_steps_per_segment = int_lit(i128::from(d.workflow.max_steps_per_segment)),
        queue_priority = int_lit(i128::from(d.queue.priority)),
    )
}

fn flat_default_sections() -> Vec<String> {
    let d = CLIENT_DEFAULTS;
    vec![
        int_const("DATABASE_POOL_SIZE", i128::from(d.database.pool_size)),
        seconds_const(
            "DATABASE_ACQUIRE_TIMEOUT_SECONDS",
            d.database.acquire_timeout,
        ),
        seconds_const("DATABASE_RECYCLE_AFTER_SECONDS", d.database.recycle_after),
        seconds_const(
            "DATABASE_CLOSE_IDLE_AFTER_SECONDS",
            d.database.close_idle_after,
        ),
        seconds_const(
            "DATABASE_TCP_USER_TIMEOUT_SECONDS",
            d.database.tcp_user_timeout,
        ),
        int_const(
            "CLUSTER_STORED_VALUE_LIMIT_BYTES",
            i128::from(d.cluster.stored_value_limit_bytes),
        ),
        seconds_const("CLUSTER_REPEAT_RECORDS_SECONDS", d.cluster.repeat_records),
        seconds_const(
            "CLUSTER_WORKER_SNAPSHOTS_SECONDS",
            d.cluster.worker_snapshots,
        ),
        seconds_const(
            "CLUSTER_INCIDENT_RECORDS_SECONDS",
            d.cluster.incident_records,
        ),
        int_const(
            "CLUSTER_BATCHES_AT_ONCE",
            i128::from(d.cluster.batches_at_once),
        ),
        int_const(
            "CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS",
            i128::from(d.cluster.lock_entries_for_other_apps),
        ),
        seconds_const(
            "WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT_SECONDS",
            d.workflow_policy.wake_up_time_limit,
        ),
        seconds_const(
            "WORKFLOW_POLICY_WAKE_UP_TIME_SLICE_SECONDS",
            d.workflow_policy.wake_up_time_slice,
        ),
        seconds_const("WORKFLOW_POLICY_LINGER_SECONDS", d.workflow_policy.linger),
        seconds_const("WORKER_CLAIM_LEASE_SECONDS", d.worker.claim_lease),
        seconds_const("WORKER_BEAT_INTERVAL_SECONDS", d.worker.beat_interval),
        seconds_const("WORKER_SELF_STOP_AFTER_SECONDS", d.worker.self_stop_after),
        seconds_const("WORKER_LIVENESS_MARGIN_SECONDS", d.worker.liveness_margin),
        seconds_const(
            "WORKER_SHUTDOWN_WAIT_LIMIT_SECONDS",
            d.worker.shutdown_wait_limit,
        ),
        seconds_const(
            "SCHEDULER_CHECK_INTERVAL_SECONDS",
            d.scheduler.check_interval,
        ),
        int_const(
            "WORKFLOW_MAX_STEPS_PER_SEGMENT",
            i128::from(d.workflow.max_steps_per_segment),
        ),
        int_const("QUEUE_DEFAULT_PRIORITY", i128::from(d.queue.priority)),
    ]
}

fn core_bound_sections() -> Vec<String> {
    vec![
        int_const("WIRE_META_MAXIMUM", WIRE_META_MAXIMUM as i128),
        int_const(
            "CONTEXT_WIRE_META_MAXIMUM",
            CONTEXT_WIRE_META_MAXIMUM as i128,
        ),
        int_const("TEST_WIRE_META_MAXIMUM", TEST_WIRE_META_MAXIMUM as i128),
        int_const("STORED_VALUE_MAXIMUM", STORED_VALUE_MAXIMUM as i128),
        int_const(
            "GIVE_UP_AFTER_MAXIMUM_MICROSECONDS",
            i128::from(GIVE_UP_AFTER_MAXIMUM_MICROSECONDS),
        ),
        int_const(
            "OUTPUT_CHUNK_BYTES_MAXIMUM",
            OUTPUT_CHUNK_BYTES_MAXIMUM as i128,
        ),
        int_const("RECORDED_VALUE_MAXIMUM", RECORDED_VALUE_MAXIMUM as i128),
        int_const("MAX_VALUE_JSON_DEPTH", MAX_VALUE_JSON_DEPTH as i128),
        int_const("KEY_TEXT_PLAIN_MAXIMUM", KEY_TEXT_PLAIN_MAXIMUM as i128),
        int_const("MATCH_KEY_PLAIN_MAXIMUM", MATCH_KEY_PLAIN_MAXIMUM as i128),
        int_const("BATCH_ITEM_MAXIMUM", BATCH_ITEM_MAXIMUM as i128),
        int_const(
            "GRAPH_BLUEPRINT_DATA_VERSION",
            i128::from(GRAPH_BLUEPRINT_DATA_VERSION),
        ),
        int_const(
            "GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM",
            GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM as i128,
        ),
        int_const(
            "GRAPH_JOIN_TREE_MAX_DEPTH",
            GRAPH_JOIN_TREE_MAX_DEPTH as i128,
        ),
        int_const(
            "GRAPH_JOIN_TREE_MAX_NODES",
            GRAPH_JOIN_TREE_MAX_NODES as i128,
        ),
        int_const("CHECK_TEXT_MAXIMUM_BYTES", CHECK_TEXT_MAXIMUM_BYTES as i128),
        int_const(
            "CHECK_PROBLEM_LIST_MAXIMUM",
            CHECK_PROBLEM_LIST_MAXIMUM as i128,
        ),
        int_const(
            "BODY_SCAN_SOURCE_MAXIMUM_BYTES",
            BODY_SCAN_SOURCE_MAXIMUM_BYTES as i128,
        ),
        int_const(
            "BODY_SCAN_DEPTH_MAXIMUM",
            i128::from(BODY_SCAN_DEPTH_MAXIMUM),
        ),
        int_const(
            "CHILD_NESTING_WALK_DEPTH_MAXIMUM",
            i128::from(CHILD_NESTING_WALK_DEPTH_MAXIMUM),
        ),
        int_const(
            "DEFAULT_WAKE_UP_CRASH_LIMIT",
            i128::from(DEFAULT_WAKE_UP_CRASH_LIMIT),
        ),
        int_const(
            "RUN_UNTIL_IDLE_ITEMS_MINIMUM",
            i128::from(RUN_UNTIL_IDLE_ITEMS_MINIMUM),
        ),
        int_const(
            "RUN_UNTIL_IDLE_ITEMS_MAXIMUM",
            i128::from(RUN_UNTIL_IDLE_ITEMS_MAXIMUM),
        ),
        int_const("EVENT_CONTRACT_VERSION", i128::from(EVENT_CONTRACT_VERSION)),
        int_const("PROTOCOL_VERSION", i128::from(PROTOCOL_VERSION)),
    ]
}

/// Render the full text of `defaults.ts`. Pure.
pub fn render_defaults_module() -> String {
    let mut sections = vec![client_defaults_object()];
    sections.extend(flat_default_sections());
    sections.extend(core_bound_sections());
    module_text(&sections)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_module_pins_client_defaults_and_core_bounds() {
        let rendered = render_defaults_module();
        for expected in [
            "export const CLIENT_DEFAULTS = {",
            "export const DATABASE_POOL_SIZE = 15;",
            "export const WORKFLOW_MAX_STEPS_PER_SEGMENT = 1000;",
            "export const CLUSTER_STORED_VALUE_LIMIT_BYTES = 8_388_608;",
            "export const GRAPH_JOIN_TREE_MAX_DEPTH = 16;",
            "export const GRAPH_JOIN_TREE_MAX_NODES = 16_384;",
            "export const EVENT_CONTRACT_VERSION = 30;",
            "export const WIRE_META_MAXIMUM =",
            "export const CONTEXT_WIRE_META_MAXIMUM =",
            "export const TEST_WIRE_META_MAXIMUM = 256;",
        ] {
            assert!(rendered.contains(expected), "missing {expected}");
        }
        let protocol_version = format!("export const PROTOCOL_VERSION = {PROTOCOL_VERSION};");
        assert!(
            rendered.contains(&protocol_version),
            "missing {protocol_version}"
        );
    }
}
