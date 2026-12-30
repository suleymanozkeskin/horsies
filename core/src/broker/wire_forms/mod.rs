//! How the types of this layer stand on the wire: the shape, the reader and the writer of each.

pub(crate) mod sends_keyed_answers;

pub(crate) mod sends_answers;

pub(crate) mod reads_workflow_records;

pub(crate) mod reads_task_records;

pub(crate) mod reads_codes;

pub(crate) mod reads_arguments;

pub(crate) mod feed_ops_kit;

pub(crate) mod feed_ops_runs;

pub(crate) mod feed_ops_ops;

pub(crate) mod feed_ops_health;

pub(crate) mod feed_ops_feed;

pub(crate) mod commands_values;

pub(crate) mod commands_schedules;

pub(crate) mod commands_queues_limits;

pub(crate) mod commands_fires;

pub(crate) mod caller_answers;

pub(crate) mod shared;

pub(crate) mod sends_values;

pub(crate) mod commands_types;

pub(crate) mod reads_answers;

pub(crate) mod sends_requests;
