//! The statements of the run list.
//!
//! Every statement is one snapshot: it reads the feed head (`pos`), a driver
//! of at most one more row than the page size (`d`), and the summary columns
//! of the driven runs (`page`), and returns one row for every run of the page
//! or, for an empty page, one row of NULLs beside the feed position. Every
//! row carries the same columns, so one decoder reads every list.
//!
//! The columns after `feed_position`: `key_time`, `key_xact`, `key_seq` (the
//! keyset of the driver; NULL where a list has none), `kind` (1 task run, 2
//! workflow run), `run_id`, `class`, `name`, `version`, `sent_at`,
//! `task_live_state`, `task_end_outcome`, `wf_state`, `form` (the stored form
//! of a workflow; NULL for a task run), `pause_reason` (NULL for a run that is
//! not paused), and the quarantine columns `q_reason`, `q_event_seq`, `q_at`,
//! `q_detail`.

use perennial_core_db::db::{ParameterType, TypedStatement};

macro_rules! position {
    () => {
        "WITH pos AS (SELECT next_position - 1 AS feed_position \
                      FROM perennial.perennial_feed_counter), "
    };
}

macro_rules! task_tail {
    () => {
        ", page AS ( \
             SELECT d.key_time, d.key_xact, d.key_seq, 1::smallint AS kind, t.id AS run_id, \
                    t.retention_class_id AS class, tn.name AS name, NULL::smallint AS version, \
                    t.sent_at AS sent_at, q.state AS task_live_state, \
                    e.outcome AS task_end_outcome, NULL::smallint AS wf_state, \
                    NULL::smallint AS form, NULL::smallint AS pause_reason, \
                    NULL::smallint AS q_reason, NULL::bigint AS q_event_seq, \
                    NULL::timestamptz AS q_at, NULL::bytea AS q_detail \
             FROM d \
             JOIN perennial.perennial_task_runs t \
               ON t.id = d.run_id AND t.retention_class_id = d.class \
             JOIN perennial.perennial_task_names tn ON tn.task_name_id = t.task_name_id \
             LEFT JOIN perennial.perennial_attempt_queue q ON q.task_run_id = t.id \
             LEFT JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
         )"
    };
}

macro_rules! workflow_tail {
    () => {
        ", page AS ( \
             SELECT d.key_time, d.key_xact, d.key_seq, 2::smallint AS kind, w.id AS run_id, \
                    w.retention_class_id AS class, wf.name AS name, v.version AS version, \
                    w.started_at AS sent_at, NULL::smallint AS task_live_state, \
                    NULL::smallint AS task_end_outcome, w.state AS wf_state, \
                    wf.form AS form, w.pause_reason AS pause_reason, \
                    w.quarantine_reason AS q_reason, w.quarantine_event_seq AS q_event_seq, \
                    w.quarantined_at AS q_at, w.quarantine_detail AS q_detail \
             FROM d \
             JOIN perennial.perennial_workflow_runs w \
               ON w.id = d.run_id AND w.retention_class_id = d.class \
             JOIN perennial.perennial_workflow_versions v \
               ON v.workflow_version_id = w.workflow_version_id \
             JOIN perennial.perennial_workflows wf ON wf.workflow_id = v.workflow_id \
         )"
    };
}

macro_rules! finish {
    () => {
        " SELECT pos.feed_position, page.* FROM pos LEFT JOIN page ON true \
          ORDER BY page.key_time DESC NULLS LAST, page.key_xact DESC NULLS LAST, \
                   page.key_seq, page.run_id DESC, page.class DESC"
    };
}

/// The open entries of one part of the open task runs. `$predicate` is the
/// predicate of the partial index that holds the part, and `$states` the
/// parameter with the wanted stored states of the part. A part with no wanted
/// state reads no row.
macro_rules! open_entries {
    ($predicate:literal, $states:literal) => {
        concat!(
            "(SELECT q.task_run_id AS run_id, q.retention_class_id AS class \
              FROM perennial.perennial_attempt_queue q \
              WHERE pg_catalog.cardinality(",
            $states,
            "::smallint[]) > 0 AND ",
            $predicate,
            " AND q.state = ANY (",
            $states,
            ") AND ($1::text IS NULL OR q.task_name_id = \
                     (SELECT n.task_name_id FROM perennial.perennial_task_names n WHERE n.name = $1)) \
                AND (q.task_run_id, q.retention_class_id) < ($5::uuid, $6::smallint) \
              ORDER BY q.task_run_id DESC, q.retention_class_id DESC \
              LIMIT $7::bigint)"
        )
    };
}

/// The open task runs, newest first. Each part reads the index of its states:
/// the waiting entries by run id, the parked ones by
/// `perennial_attempt_queue_parked`, the held ones by
/// `perennial_attempt_queue_lease`. `$1` name, `$2` waiting states, `$3` parked
/// states, `$4` held states (stored codes; empty: not wanted), `$5` and `$6` the
/// run and the class below which the page starts, `$7` rows. No index holds the
/// entries of one task, so the list of a rare task reads the entries of the
/// other tasks too.
pub(super) static OPEN_TASK_RUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_open_task_runs",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, u.run_id, u.class, NULL::bigint AS key_xact, \
                  NULL::integer AS key_seq \
           FROM (",
        open_entries!("true", "$2"),
        " UNION ALL ",
        open_entries!("q.parked_at IS NOT NULL", "$3"),
        " UNION ALL ",
        open_entries!("q.claimed_at IS NOT NULL", "$4"),
        ") u \
           ORDER BY u.run_id DESC, u.class DESC \
           LIMIT $7::bigint \
         )",
        task_tail!(),
        finish!()
    ),
    &[
        ParameterType::Text,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The ended task runs that are not the runs of steps, by end time, the last
/// end first; the end position and the run part equal times. `$1` name, `$2`
/// outcomes (stored codes), `$3` to `$6` the end time, the end position, the run
/// and the class below which the page starts, `$7` rows. Each outcome of each
/// task is one range of `perennial_task_run_ends_by_end_time`. The start is always
/// given, because the planner takes no index range from a parameter that can be
/// NULL; a time bound of the caller is a start too.
pub static ENDED_TASK_RUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_ended_task_runs",
    concat!(
        position!(),
        "d AS ( \
           SELECT ended.ended_at AS key_time, ended.task_run_id AS run_id, \
                  ended.retention_class_id AS class, ended.xact_id AS key_xact, \
                  NULL::integer AS key_seq \
           FROM perennial.perennial_task_names n \
           CROSS JOIN pg_catalog.unnest($2::smallint[]) AS o(outcome) \
           CROSS JOIN LATERAL ( \
             SELECT e.task_run_id, e.retention_class_id, e.xact_id, e.ended_at \
             FROM perennial.perennial_task_run_ends e \
             WHERE e.task_name_id = n.task_name_id AND e.outcome = o.outcome \
               AND e.origin <> 4 \
               AND (e.ended_at, e.xact_id, e.task_run_id, e.retention_class_id) \
                   < ($3::timestamptz, $4::bigint, $5::uuid, $6::smallint) \
             ORDER BY e.ended_at DESC, e.xact_id DESC, e.task_run_id DESC, \
                      e.retention_class_id DESC \
             LIMIT $7::bigint \
           ) ended \
           WHERE ($1::text IS NULL OR n.name = $1) \
           ORDER BY ended.ended_at DESC, ended.xact_id DESC, ended.task_run_id DESC, \
                    ended.retention_class_id DESC \
           LIMIT $7::bigint \
         )",
        task_tail!(),
        finish!()
    ),
    &[
        ParameterType::Text,
        ParameterType::Int2Array,
        ParameterType::Timestamptz,
        ParameterType::Int8,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The ended workflow runs, ordered as [`ENDED_TASK_RUNS`]. `$1` name, `$2`
/// version, `$3` ended states (stored codes), `$4` whether the child runs are in
/// the list, `$5` to `$8` the end time, the end position, the run and the class
/// below which the page starts, `$9` rows. The child runs and the other runs of a
/// state are one range each of `perennial_workflow_runs_ended`.
pub static ENDED_WORKFLOW_RUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_ended_workflow_runs",
    concat!(
        position!(),
        "d AS ( \
           SELECT ended.ended_at AS key_time, ended.id AS run_id, \
                  ended.retention_class_id AS class, ended.ended_xact_id AS key_xact, \
                  NULL::integer AS key_seq \
           FROM perennial.perennial_workflow_versions v \
           JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
           CROSS JOIN pg_catalog.unnest($3::smallint[]) AS o(state) \
           CROSS JOIN (VALUES (false), (true)) AS c(is_child) \
           CROSS JOIN LATERAL ( \
             SELECT w.id, w.retention_class_id, w.ended_xact_id, w.ended_at \
             FROM perennial.perennial_workflow_runs w \
             WHERE w.workflow_version_id = v.workflow_version_id AND w.state = o.state \
               AND w.ended_xact_id IS NOT NULL AND (w.origin = 3) = c.is_child \
               AND (w.ended_at, w.ended_xact_id, w.id, w.retention_class_id) \
                   < ($5::timestamptz, $6::bigint, $7::uuid, $8::smallint) \
             ORDER BY w.ended_at DESC, w.ended_xact_id DESC, w.id DESC, \
                      w.retention_class_id DESC \
             LIMIT $9::bigint \
           ) ended \
           WHERE ($1::text IS NULL OR f.name = $1) \
             AND ($2::smallint IS NULL OR v.version = $2) \
             AND ($4::boolean OR NOT c.is_child) \
           ORDER BY ended.ended_at DESC, ended.ended_xact_id DESC, ended.id DESC, \
                    ended.retention_class_id DESC \
           LIMIT $9::bigint \
         )",
        workflow_tail!(),
        finish!()
    ),
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2Array,
        ParameterType::Bool,
        ParameterType::Timestamptz,
        ParameterType::Int8,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The task runs of the steps of a workflow run, in step order. `$1` run,
/// `$2` cursor step (NULL: first page), `$3` rows.
///
/// The driver takes only the step kinds that run a task: 1 queued, 2 inline, 3
/// database. The row of such a step names a task run of the class of the
/// workflow run, so the join drops no row that the `LIMIT` counted; a page with
/// a dropped row would read as the last one. A recorded command (7) and a
/// recorded send (18) name a task run too, but that run is no step.
pub(super) static STEPS_OF: TypedStatement = TypedStatement::new(
    "ops_list_runs_steps_of",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, s.task_run_id AS run_id, \
                  s.retention_class_id AS class, NULL::bigint AS key_xact, \
                  s.step_seq AS key_seq \
           FROM perennial.perennial_workflow_run_steps s \
           WHERE s.workflow_run_id = $1 AND s.kind IN (1, 2, 3) AND s.task_run_id IS NOT NULL \
             AND ($2::integer IS NULL OR s.step_seq > $2) \
           ORDER BY s.step_seq \
           LIMIT $3::bigint \
         )",
        task_tail!(),
        finish!()
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

/// The child workflow runs of a workflow run, in step order. `$1` parent,
/// `$2` cursor step, `$3` rows. A child has the class of its parent, and the
/// step row of a child that was refused at its start names no run, so the join
/// drops no row that the `LIMIT` counted.
pub(super) static CHILDREN_OF: TypedStatement = TypedStatement::new(
    "ops_list_runs_children_of",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, s.child_workflow_run_id AS run_id, \
                  s.retention_class_id AS class, NULL::bigint AS key_xact, \
                  s.step_seq AS key_seq \
           FROM perennial.perennial_workflow_run_steps s \
           WHERE s.workflow_run_id = $1 AND s.child_workflow_run_id IS NOT NULL \
             AND ($2::integer IS NULL OR s.step_seq > $2) \
           ORDER BY s.step_seq \
           LIMIT $3::bigint \
         )",
        workflow_tail!(),
        finish!()
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Int8,
    ],
);

/// The reruns of a task run, newest first. `$1` source, `$2` cursor run,
/// `$3` cursor class, `$4` rows.
pub(super) static TASK_RERUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_task_reruns",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, t.id AS run_id, t.retention_class_id AS class, \
                  NULL::bigint AS key_xact, NULL::integer AS key_seq \
           FROM perennial.perennial_task_runs t \
           WHERE t.rerun_of_task_run_id = $1 \
             AND ($2::uuid IS NULL OR (t.id, t.retention_class_id) < ($2, $3::smallint)) \
           ORDER BY t.id DESC, t.retention_class_id DESC \
           LIMIT $4::bigint \
         )",
        task_tail!(),
        finish!()
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The reruns of a workflow run, newest first. Parameters as
/// [`TASK_RERUNS`].
pub(super) static WORKFLOW_RERUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_workflow_reruns",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, w.id AS run_id, w.retention_class_id AS class, \
                  NULL::bigint AS key_xact, NULL::integer AS key_seq \
           FROM perennial.perennial_workflow_runs w \
           WHERE w.rerun_of_workflow_run_id = $1 \
             AND ($2::uuid IS NULL OR (w.id, w.retention_class_id) < ($2, $3::smallint)) \
           ORDER BY w.id DESC, w.retention_class_id DESC \
           LIMIT $4::bigint \
         )",
        workflow_tail!(),
        finish!()
    ),
    &[
        ParameterType::Uuid,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);

/// The open runs of one workflow version in one part of the open workflow
/// runs, as [`open_entries!`] for task runs.
macro_rules! open_runs_of_version {
    ($predicate:literal, $states:literal) => {
        concat!(
            "(SELECT w.id, w.retention_class_id \
              FROM perennial.perennial_workflow_runs w \
              WHERE pg_catalog.cardinality(",
            $states,
            "::smallint[]) > 0 AND w.workflow_version_id = v.workflow_version_id AND (",
            $predicate,
            ") AND w.state = ANY (",
            $states,
            ") AND (w.id, w.retention_class_id) < ($5::uuid, $6::smallint) \
              ORDER BY w.id DESC, w.retention_class_id DESC \
              LIMIT $7::bigint)"
        )
    };
}

/// The open workflow runs that are not quarantined, newest first. The active
/// and the ending runs come from the index of the open runs, the paused ones
/// from the index of the stopped runs. `$1` name, `$2` version, `$3` states that
/// are not stopped, `$4` paused states (stored codes; empty: not wanted), `$5`
/// and `$6` the run and the class below which the page starts, `$7` rows. The
/// index of the open runs holds the stopped runs too, so the list reads the
/// newer stopped runs of a version beside its active ones.
pub static OPEN_WORKFLOW_RUNS: TypedStatement = TypedStatement::new(
    "ops_list_runs_open_workflow_runs",
    concat!(
        position!(),
        "d AS ( \
           SELECT NULL::timestamptz AS key_time, newest.id AS run_id, \
                  newest.retention_class_id AS class, NULL::bigint AS key_xact, \
                  NULL::integer AS key_seq \
           FROM perennial.perennial_workflow_versions v \
           JOIN perennial.perennial_workflows f ON f.workflow_id = v.workflow_id \
           CROSS JOIN LATERAL (",
        open_runs_of_version!("w.ended_at IS NULL", "$3"),
        " UNION ALL ",
        open_runs_of_version!(
            "w.pause_reason IS NOT NULL OR w.quarantine_reason IS NOT NULL",
            "$4"
        ),
        ") newest \
           WHERE ($1::text IS NULL OR f.name = $1) \
             AND ($2::smallint IS NULL OR v.version = $2) \
           ORDER BY newest.id DESC, newest.retention_class_id DESC \
           LIMIT $7::bigint \
         )",
        workflow_tail!(),
        finish!()
    ),
    &[
        ParameterType::Text,
        ParameterType::Int2,
        ParameterType::Int2Array,
        ParameterType::Int2Array,
        ParameterType::Uuid,
        ParameterType::Int2,
        ParameterType::Int8,
    ],
);
