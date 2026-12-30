//! Render `_catalog/defaults.py`: configuration defaults from `CLIENT_DEFAULTS`
//! and wire/value bounds published by perennial-core.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core::check::{
    BODY_SCAN_DEPTH_MAXIMUM, BODY_SCAN_SOURCE_MAXIMUM_BYTES, CHECK_PROBLEM_LIST_MAXIMUM,
    CHECK_TEXT_MAXIMUM_BYTES, CHILD_NESTING_WALK_DEPTH_MAXIMUM,
};
use perennial_core::client::CLIENT_DEFAULTS;
use perennial_core::host::{
    BATCH_ITEM_MAXIMUM, GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM, GRAPH_BLUEPRINT_DATA_VERSION,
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

use crate::python_text::{string_literal, GENERATED_HEADER};

/// The file name of the defaults module inside `_catalog/`.
pub const DEFAULTS_MODULE_FILE: &str = "defaults.py";

struct ConstEntry {
    name: &'static str,
    value: String,
    annotation: &'static str,
}

fn int_const(name: &'static str, value: impl std::fmt::Display) -> ConstEntry {
    ConstEntry {
        name,
        value: value.to_string(),
        annotation: "Final[int]",
    }
}

fn timedelta_secs(name: &'static str, seconds: u64) -> ConstEntry {
    ConstEntry {
        name,
        value: format!("timedelta(seconds={seconds})"),
        annotation: "Final[timedelta]",
    }
}

fn config_default_entries() -> Vec<ConstEntry> {
    let d = CLIENT_DEFAULTS;
    vec![
        int_const("DATABASE_POOL_SIZE", d.database.pool_size),
        timedelta_secs(
            "DATABASE_ACQUIRE_TIMEOUT",
            d.database.acquire_timeout.as_secs(),
        ),
        timedelta_secs("DATABASE_RECYCLE_AFTER", d.database.recycle_after.as_secs()),
        timedelta_secs(
            "DATABASE_CLOSE_IDLE_AFTER",
            d.database.close_idle_after.as_secs(),
        ),
        timedelta_secs(
            "DATABASE_TCP_USER_TIMEOUT",
            d.database.tcp_user_timeout.as_secs(),
        ),
        int_const(
            "CLUSTER_STORED_VALUE_LIMIT_BYTES",
            d.cluster.stored_value_limit_bytes,
        ),
        timedelta_secs("CLUSTER_REPEAT_RECORDS", d.cluster.repeat_records.as_secs()),
        timedelta_secs(
            "CLUSTER_WORKER_SNAPSHOTS",
            d.cluster.worker_snapshots.as_secs(),
        ),
        timedelta_secs(
            "CLUSTER_INCIDENT_RECORDS",
            d.cluster.incident_records.as_secs(),
        ),
        int_const("CLUSTER_BATCHES_AT_ONCE", d.cluster.batches_at_once),
        int_const(
            "CLUSTER_LOCK_ENTRIES_FOR_OTHER_APPS",
            d.cluster.lock_entries_for_other_apps,
        ),
        timedelta_secs(
            "WORKFLOW_POLICY_WAKE_UP_TIME_LIMIT",
            d.workflow_policy.wake_up_time_limit.as_secs(),
        ),
        timedelta_secs(
            "WORKFLOW_POLICY_WAKE_UP_TIME_SLICE",
            d.workflow_policy.wake_up_time_slice.as_secs(),
        ),
        timedelta_secs("WORKFLOW_POLICY_LINGER", d.workflow_policy.linger.as_secs()),
        timedelta_secs("WORKER_CLAIM_LEASE", d.worker.claim_lease.as_secs()),
        timedelta_secs("WORKER_BEAT_INTERVAL", d.worker.beat_interval.as_secs()),
        timedelta_secs("WORKER_SELF_STOP_AFTER", d.worker.self_stop_after.as_secs()),
        timedelta_secs("WORKER_LIVENESS_MARGIN", d.worker.liveness_margin.as_secs()),
        timedelta_secs(
            "WORKER_SHUTDOWN_WAIT_LIMIT",
            d.worker.shutdown_wait_limit.as_secs(),
        ),
        timedelta_secs(
            "SCHEDULER_CHECK_INTERVAL",
            d.scheduler.check_interval.as_secs(),
        ),
        int_const(
            "WORKFLOW_MAX_STEPS_PER_SEGMENT",
            d.workflow.max_steps_per_segment,
        ),
        int_const("QUEUE_DEFAULT_PRIORITY", d.queue.priority),
    ]
}

fn wire_bound_entries() -> Vec<ConstEntry> {
    vec![
        int_const("WIRE_META_MAXIMUM", WIRE_META_MAXIMUM),
        int_const("CONTEXT_WIRE_META_MAXIMUM", CONTEXT_WIRE_META_MAXIMUM),
        int_const("TEST_WIRE_META_MAXIMUM", TEST_WIRE_META_MAXIMUM),
        int_const("STORED_VALUE_MAXIMUM", STORED_VALUE_MAXIMUM),
        int_const(
            "GIVE_UP_AFTER_MAXIMUM_MICROSECONDS",
            GIVE_UP_AFTER_MAXIMUM_MICROSECONDS,
        ),
        int_const("OUTPUT_CHUNK_BYTES_MAXIMUM", OUTPUT_CHUNK_BYTES_MAXIMUM),
        int_const("RECORDED_VALUE_MAXIMUM", RECORDED_VALUE_MAXIMUM),
        int_const("MAX_VALUE_JSON_DEPTH", MAX_VALUE_JSON_DEPTH),
        int_const("KEY_TEXT_PLAIN_MAXIMUM", KEY_TEXT_PLAIN_MAXIMUM),
        int_const("MATCH_KEY_PLAIN_MAXIMUM", MATCH_KEY_PLAIN_MAXIMUM),
        int_const("BATCH_ITEM_MAXIMUM", BATCH_ITEM_MAXIMUM),
        int_const("GRAPH_BLUEPRINT_DATA_VERSION", GRAPH_BLUEPRINT_DATA_VERSION),
        int_const(
            "GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM",
            GRAPH_BLUEPRINT_DATA_TEXT_MAXIMUM,
        ),
        int_const("CHECK_TEXT_MAXIMUM_BYTES", CHECK_TEXT_MAXIMUM_BYTES),
        int_const("CHECK_PROBLEM_LIST_MAXIMUM", CHECK_PROBLEM_LIST_MAXIMUM),
        int_const(
            "BODY_SCAN_SOURCE_MAXIMUM_BYTES",
            BODY_SCAN_SOURCE_MAXIMUM_BYTES,
        ),
        int_const("BODY_SCAN_DEPTH_MAXIMUM", BODY_SCAN_DEPTH_MAXIMUM),
        int_const(
            "CHILD_NESTING_WALK_DEPTH_MAXIMUM",
            CHILD_NESTING_WALK_DEPTH_MAXIMUM,
        ),
        int_const("DEFAULT_WAKE_UP_CRASH_LIMIT", DEFAULT_WAKE_UP_CRASH_LIMIT),
        int_const("RUN_UNTIL_IDLE_ITEMS_MINIMUM", RUN_UNTIL_IDLE_ITEMS_MINIMUM),
        int_const("RUN_UNTIL_IDLE_ITEMS_MAXIMUM", RUN_UNTIL_IDLE_ITEMS_MAXIMUM),
    ]
}

fn all_entries() -> Vec<ConstEntry> {
    let mut entries = config_default_entries();
    entries.extend(wire_bound_entries());
    entries
}

/// Render `_catalog/defaults.py`.
pub fn render_defaults_module() -> String {
    let entries = all_entries();
    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str(
        "\"\"\"Client configuration defaults and wire bounds from perennial-core.\"\"\"\n\n",
    );
    text.push_str("from __future__ import annotations\n\n");
    text.push_str("from datetime import timedelta\nfrom typing import Final\n\n");
    text.push_str("__all__ = [\n");
    for entry in &entries {
        text.push_str(&format!("    {},\n", string_literal(entry.name)));
    }
    text.push_str("]\n\n");
    for entry in &entries {
        text.push_str(&format!(
            "{}: {} = {}\n",
            entry.name, entry.annotation, entry.value
        ));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_module_pins_client_defaults() {
        let rendered = render_defaults_module();
        assert!(rendered.contains("DATABASE_POOL_SIZE: Final[int] = 15\n"));
        assert!(rendered.contains("WORKFLOW_MAX_STEPS_PER_SEGMENT: Final[int] = 1000\n"));
        assert!(rendered.contains("QUEUE_DEFAULT_PRIORITY: Final[int] = 50\n"));
        assert!(rendered.contains("CLUSTER_STORED_VALUE_LIMIT_BYTES: Final[int] = 8388608\n"));
        assert!(rendered.contains("MAX_VALUE_JSON_DEPTH: Final[int] = 200\n"));
    }
}
