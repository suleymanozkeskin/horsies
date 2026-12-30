//! The check problem of a transaction pooler whose sessions do not have the planner
//! settings of the core: the live check gives it, and the start of a worker logs it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_core_db::db::{connect_query_of_a_pooler_entry, OtherSetting};
use perennial_core_model::check_words::problem::{
    CheckProblem, CheckSeverity, NoSourceCause, ProblemLocation,
};
use perennial_core_model::check_words::problem_code::CheckProblemCode;

/// The check problem of a pooled session that has `lacking` with other values than the
/// core needs. Its text holds the line for the entry of PgBouncer. Pure.
pub fn planner_settings_problem(lacking: &[OtherSetting]) -> CheckProblem {
    let found: Vec<String> = lacking
        .iter()
        .map(|setting| format!("{} = {} ({})", setting.name, setting.value, setting.source))
        .collect();
    CheckProblem::new(
        CheckProblemCode::PooledSessionLacksPlannerSettings,
        CheckSeverity::Finding,
        "server",
        &format!(
            "a session behind the transaction pooler has {}: a claim can be slower, no answer \
             changes. The entry of Perennial in pgbouncer.ini needs: {}",
            found.join(", "),
            connect_query_of_a_pooler_entry()
        ),
        ProblemLocation::no_source(NoSourceCause::ServerSetting),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_problem_names_each_setting_its_source_and_the_line_of_the_pooler() {
        let lacking = [
            OtherSetting {
                name: "jit",
                value: "on".to_owned(),
                source: "default".to_owned(),
            },
            OtherSetting {
                name: "enable_seqscan",
                value: "on".to_owned(),
                source: "configuration file".to_owned(),
            },
        ];
        let problem = planner_settings_problem(&lacking);
        assert_eq!(
            problem.detail.as_str(),
            format!(
                "a session behind the transaction pooler has jit = on (default), \
                 enable_seqscan = on (configuration file): a claim can be slower, no answer \
                 changes. The entry of Perennial in pgbouncer.ini needs: {}",
                connect_query_of_a_pooler_entry()
            )
        );
    }
}
