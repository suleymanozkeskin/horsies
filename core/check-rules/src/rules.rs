//! The table: one rule for each code that only a client produces.

#![deny(
    clippy::too_many_lines,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::floors;
use crate::Detection::{BodyScan, NoFloorList};
use crate::Hint::{NoReplacement, Replace};
use crate::Rule;

const fn rule(
    code: &'static str,
    text: &'static str,
    hint: crate::Hint,
    detection: crate::Detection,
) -> Rule {
    Rule {
        code,
        text,
        hint,
        detection,
    }
}

/// The rules, grouped by kind of mistake.
pub const RULES: [Rule; 31] = [
    rule(
        "NODE_VALUE_USED_OUTSIDE_INPUT",
        "The builder of a graph uses the value of a node as a plain value instead of placing it in the input of a node.",
        Replace("place the node in the input of the node that needs its value"),
        NoFloorList,
    ),
    rule(
        "NODE_OF_ANOTHER_BUILDER",
        "A node that one run of a builder made is used in another run of a builder.",
        Replace("make the node inside the run of the builder that uses it"),
        NoFloorList,
    ),
    rule(
        "GRAPH_BUILDER_READS_CLOCK",
        "The builder of a graph reads the clock; the builder runs again later, so the graph can change.",
        Replace("take the time as an input of the graph"),
        BodyScan(floors::CLOCK),
    ),
    rule(
        "GRAPH_BUILDER_RAISED_ON_CHECK_INPUT",
        "The builder of a graph raised an error on a check input.",
        NoReplacement,
        NoFloorList,
    ),
    rule(
        "GRAPH_CHECK_INPUT_DOES_NOT_ENCODE",
        "A check input of a graph builder does not encode as the input of its workflow.",
        Replace("give a check input that the input type of the workflow accepts"),
        NoFloorList,
    ),
    rule(
        "TYPE_CANNOT_CROSS_WIRE",
        "A declared type does not round-trip through the codec of this client.",
        Replace("declare a type that the codec of this client can round-trip"),
        NoFloorList,
    ),
    rule(
        "RUN_LIMIT_KEY_OF_ANOTHER_INPUT",
        "The key of a run limit reads another input than the input of the task or workflow.",
        Replace("key the run limit on a field of the input of the same definition"),
        NoFloorList,
    ),
    rule(
        "SCHEDULE_INPUT_DOES_NOT_FIT",
        "The stored input of a code schedule does not decode as the input of its target.",
        Replace("give the schedule an input that the input type of its target accepts"),
        NoFloorList,
    ),
    rule(
        "END_HOOK_INPUT_TYPE_MISMATCH",
        "The input of an end hook target is not the end hook input of its subject.",
        Replace("take the end hook input of the subject as the input of the target"),
        NoFloorList,
    ),
    rule(
        "CHILD_NESTING_CANNOT_END",
        "Child graph nodes with a fixed input start graphs that nest again without end.",
        Replace("give the child a computed input, or end the nesting"),
        NoFloorList,
    ),
    rule(
        "DURABLE_BODY_READS_CLOCK",
        "The body of a durable function reads the clock; a replay reads another time.",
        Replace("read the time through the context of the body"),
        BodyScan(floors::CLOCK),
    ),
    rule(
        "DURABLE_BODY_READS_RANDOMNESS",
        "The body of a durable function reads randomness; a replay reads other values.",
        Replace("take a value or an id from the context, or record the value"),
        BodyScan(floors::RANDOMNESS),
    ),
    rule(
        "DURABLE_BODY_CALLS_NETWORK",
        "The body of a durable function calls the network outside a step.",
        Replace("do the call in a step"),
        BodyScan(floors::NETWORK),
    ),
    rule(
        "DURABLE_BODY_CALLS_DATABASE",
        "The body of a durable function calls a database outside a step.",
        Replace("do the call in a step"),
        BodyScan(floors::DATABASE),
    ),
    rule(
        "DURABLE_BODY_READS_ENVIRONMENT",
        "The body of a durable function reads environment variables; a replay can read other values.",
        Replace("pass the value as a step input"),
        BodyScan(floors::ENVIRONMENT),
    ),
    rule(
        "DURABLE_BODY_READS_FILE",
        "The body of a durable function reads or writes files outside a step.",
        Replace("do the file work in a step"),
        BodyScan(floors::FILE),
    ),
    rule(
        "DURABLE_BODY_UNORDERED_ITERATION",
        "The body of a durable function iterates an unordered collection; the order changes between processes.",
        Replace("iterate a sorted list"),
        BodyScan(floors::UNORDERED_ITERATION),
    ),
    rule(
        "DURABLE_BODY_CONCURRENCY_PRIMITIVE",
        "The body of a durable function runs calls at once or starts tasks or threads; the context allows one call at a time.",
        Replace("wait for all of the steps with one call, or run steps one after the other"),
        BodyScan(floors::CONCURRENCY),
    ),
    rule(
        "DURABLE_BODY_SWALLOWS_SUSPEND",
        "The body of a durable function catches the private signal that suspends it.",
        Replace("catch a narrower error"),
        BodyScan(floors::SWALLOWED_SUSPEND),
    ),
    rule(
        "BODY_SOURCE_NOT_AVAILABLE",
        "The source of a body is not available, so the body scan did not run on it.",
        NoReplacement,
        NoFloorList,
    ),
    rule(
        "BODY_SCAN_BOUND_REACHED",
        "The body is larger or deeper than a bound of the body scan, so the scan did not finish on it.",
        Replace("split the body into smaller functions"),
        NoFloorList,
    ),
    rule(
        "RECORD_FUNCTION_CALLS_HORSIES",
        "The compute of a record calls the context or horsies.",
        Replace("call the context outside the compute"),
        BodyScan(floors::RECORD_CALLS_HORSIES),
    ),
    rule(
        "RECORD_FUNCTION_DOES_IO",
        "The compute of a record does file, network or database work.",
        Replace("do the work in a step"),
        BodyScan(floors::RECORD_IO),
    ),
    rule(
        "BLOCKING_DURABLE_BODY_NEEDS_PANIC_UNWIND",
        "A blocking durable function suspends by unwinding, and the build of the program aborts on a panic.",
        Replace("build the program with the panic strategy unwind"),
        NoFloorList,
    ),
    rule(
        "PANIC_STRATEGY_IS_ABORT",
        "The program is built with the panic strategy abort, so a panic ends the process instead of failing one call.",
        Replace("build the program with the panic strategy unwind"),
        NoFloorList,
    ),
    rule(
        "PATCH_NOT_DECLARED",
        "The body asks whether a patch applies, and the definition does not declare that patch.",
        Replace("declare the patch in the definition"),
        NoFloorList,
    ),
    rule(
        "NEW_SEGMENT_OF_ANOTHER_WORKFLOW",
        "The body starts a new segment of a durable function that has another workflow name.",
        Replace("start a new segment of the same workflow"),
        NoFloorList,
    ),
    rule(
        "APP_IMPORT_RAISED",
        "Loading the module of the app raised an error.",
        NoReplacement,
        NoFloorList,
    ),
    rule(
        "OUTCOME_DISCARDED_WITHOUT_IGNORE",
        "The body drops the outcome of a horsies call with `_ = <call>` instead of the explicit discard. `check` names the line, and this finding does not refuse the app.",
        Replace("look at the outcome, or discard it with `ignore(...)`"),
        NoFloorList,
    ),
    rule(
        "DECLARED_ERROR_IS_FINAL",
        "A declared error class is final; the copy of a run subclasses the declared error, and a final class cannot be subclassed.",
        Replace("remove the final marker from the declared error class"),
        NoFloorList,
    ),
    rule(
        "SCHEDULE_OPTION_NOT_FOR_TARGET",
        "A schedule names an option that its target does not take: an option of the target call, or a task-only option on a workflow target.",
        Replace("set the priority, the deadline and the retention on the schedule, and the priority and the deadline only for a task target"),
        NoFloorList,
    ),
];
