//! Tests of the end rules of a graph run: skip chains, the cancel and the
//! pause of a run, a child's failure in its parent step, cancels at any
//! depth, joins over child nodes, and limits at a child node.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]
