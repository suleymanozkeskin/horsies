//! The CHECK constraints on the seat end of an attempt and of a wake-up, read
//! from the installed schema, hold the same closed lists as [`SeatEndCode`]:
//! the codes of a row, and the seat ends that follow the exit of a child
//! process.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use tokio_postgres::Client;

use crate::catalog::SeatEndCode;
use crate::test_support::TestDatabase;

/// A table whose rows name a seat end.
struct SeatEndRows {
    table: &'static str,
    /// The CHECK of the codes of its rows.
    codes: &'static str,
    /// The CHECK of the exit facts of its rows.
    exits: &'static str,
    /// Whether the enum gives a code to its rows.
    holds: fn(SeatEndCode) -> bool,
}

const TABLES: [SeatEndRows; 3] = [
    SeatEndRows {
        table: "horsies.horsies_task_run_ends",
        codes: "horsies_task_run_ends_ended_how_known",
        exits: "horsies_task_run_ends_exit_by_seat_end",
        holds: SeatEndCode::is_attempt_code,
    },
    SeatEndRows {
        table: "horsies.horsies_task_run_superseded_attempts",
        codes: "horsies_task_run_superseded_attempts_ended_how_known",
        exits: "horsies_task_run_superseded_attempts_exit_by_seat_end",
        holds: SeatEndCode::is_superseded_attempt_code,
    },
    SeatEndRows {
        table: "horsies.horsies_workflow_run_wake_ups",
        codes: "horsies_workflow_run_wake_ups_how_known",
        exits: "horsies_workflow_run_wake_ups_exit_by_seat_end",
        holds: SeatEndCode::is_wake_up_code,
    },
];

impl SeatEndRows {
    /// The codes that the enum gives to the rows, in code order, and of these
    /// only the ones that `also` keeps. Pure.
    fn held(&self, also: fn(SeatEndCode) -> bool) -> Vec<i16> {
        SeatEndCode::ALL
            .into_iter()
            .filter(|code| (self.holds)(*code) && also(*code))
            .map(SeatEndCode::to_db_code)
            .collect()
    }
}

/// The exit facts of a probed row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Exit {
    None,
    /// Signal 9 ended the child process.
    Killed,
}

impl Exit {
    /// The columns `exit_kind` and `exit_value` of the row.
    const fn columns(self) -> &'static str {
        match self {
            Self::None => "NULL::smallint AS exit_kind, NULL::integer AS exit_value",
            Self::Killed => "1::smallint AS exit_kind, 9 AS exit_value",
        }
    }
}

/// The codes that `constraint` of `table` allows in a row with the exit facts
/// `exit`, of all codes from 0 to twice the length of the enum.
async fn codes_allowed_by(client: &Client, table: &str, constraint: &str, exit: Exit) -> Vec<i16> {
    let expression: String = client
        .query_one(
            "SELECT pg_get_expr(conbin, conrelid) FROM pg_constraint \
             WHERE conrelid = to_regclass($1) AND conname = $2 AND contype = 'c'",
            &[&table, &constraint],
        )
        .await
        .unwrap_or_else(|error| panic!("{table} has no CHECK {constraint}: {error}"))
        .get(0);
    let last_probed = i32::try_from(2 * SeatEndCode::ALL.len()).expect("a small number of codes");
    client
        .query(
            &format!(
                "SELECT probe.ended_how FROM ( \
                     SELECT code::smallint AS ended_how, {exit} \
                     FROM generate_series(0, $1::integer) AS code) AS probe \
                 WHERE {expression} ORDER BY probe.ended_how",
                exit = exit.columns(),
            ),
            &[&last_probed],
        )
        .await
        .unwrap_or_else(|error| panic!("probe the CHECK {constraint}: {error}"))
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Each code that the enum gives to a row is stored, and a code that the enum
/// gives to other rows only, or does not know, is refused.
#[tokio::test]
async fn each_seat_end_check_allows_the_codes_of_the_enum_and_no_other() {
    let database = TestDatabase::create().await;
    for rows in &TABLES {
        assert_eq!(
            codes_allowed_by(database.client(), rows.table, rows.codes, Exit::None).await,
            rows.held(|_code| true),
            "{}",
            rows.codes
        );
    }
}

/// A row with an exit has a seat end that allows exit facts, and a row with no
/// exit has one that does not require them.
#[tokio::test]
async fn each_exit_check_follows_the_exit_facts_of_the_enum() {
    let database = TestDatabase::create().await;
    for rows in &TABLES {
        let known = rows.held(|_code| true);
        for (exit, held) in [
            (Exit::Killed, rows.held(SeatEndCode::allows_exit_facts)),
            (
                Exit::None,
                rows.held(|code| !SeatEndCode::requires_exit_facts(code)),
            ),
        ] {
            let mut allowed =
                codes_allowed_by(database.client(), rows.table, rows.exits, exit).await;
            allowed.retain(|code| known.contains(code));
            assert_eq!(allowed, held, "{} with the exit {exit:?}", rows.exits);
        }
    }
}
