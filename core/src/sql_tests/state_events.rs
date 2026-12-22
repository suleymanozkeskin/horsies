//! Every pair of a state and an event of a task run and of a workflow run.
//!
//! The common way through each operation has tests of its own. The pairs that
//! nobody lists are the ones that go wrong: a fail of a run that waits in the
//! line of its limit, the cancel of a parent whose child is quarantined, a
//! retry of a step while its run ends. Here each pair is listed.
//!
//! - A table has the closed sets of states, events and answers, and one function
//!   that gives the answer and the next state of each pair. Its matches have no
//!   wildcard: a new state or a new event does not compile until each of its pairs
//!   has an answer.
//! - A machine sends an event with the production function of that event, and reads
//!   the state of a subject from its rows.
//! - The walk ([`walk`]) runs every pair of every state that the table reaches
//!   on PostgreSQL and compares. One subject goes through many pairs, one after
//!   the other.
//! - Behind its last pair a subject settles: its due work runs and it ends. A run
//!   that does not end, or a row that stays behind, is a finding.
//!
//! | subject | table | machine |
//! |---|---|---|
//! | a task run, also with a run limit | `task_table` | `task_world` |
//! | the task run of a queued step, with its workflow run | `step_table` | `step_world` |
//! | a durable function run, also with a deadline, an end request or a parent | `run_table` | `run_machine` |
//! | a graph run | `graph_table`, on top of `run_table` | `graph_machine` |
//! | a workflow run at its run limit, up to its first wake-up | `limit_table` | `limit_machine` |
//! | a durable function run that moves to another version | `move_table` | `move_machine` |
//! | a parent run with its child run | `family_table`, on top of `run_table` | `family_machine` |
//!
//! `standing` holds what a command does to a workflow run, for every such table.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod attempt_worker;
mod family_machine;
mod family_table;
mod family_walks;
mod graph_machine;
mod graph_table;
mod graph_turn;
mod limit_machine;
mod limit_table;
mod limit_walks;
mod move_machine;
mod move_table;
mod move_walks;
mod run_body;
mod run_machine;
mod run_reach;
mod run_rows;
mod run_settle;
mod run_starts;
mod run_step;
mod run_table;
mod run_walks;
mod run_world;
mod standing;
mod step_reach;
mod step_rows;
mod step_table;
mod step_walks;
mod step_world;
mod task_calls;
mod task_reach;
mod task_rows;
mod task_table;
mod task_walks;
mod task_world;
mod walk;
mod walk_tests;
