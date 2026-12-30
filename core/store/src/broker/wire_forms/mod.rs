//! How the types of this layer stand on the wire: the shape, the reader and the writer of each.

pub(crate) mod sends_keyed_answers;

pub mod sends_answers;

pub(crate) mod reads_workflow_records;

pub mod reads_task_records;

pub mod reads_codes;

pub(crate) mod reads_arguments;

pub mod feed_ops_kit;

pub(crate) mod feed_ops_runs;

pub(crate) mod feed_ops_ops;

pub mod feed_ops_health;

pub(crate) mod feed_ops_feed;

pub mod commands_values;

pub mod commands_schedules;

pub(crate) mod commands_queues_limits;

pub mod commands_fires;

pub mod caller_answers;

pub mod shared;

pub mod sends_values;

pub mod commands_types;

pub mod reads_answers;

pub mod sends_requests;
