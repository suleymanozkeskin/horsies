//! The planner settings and the search path of the core
//! ([`core_statement_settings`](super::core_statement_settings)) on a server session that a
//! transaction pooler shares.
//!
//! A connection that keeps its session sets them itself. Behind PgBouncer in transaction mode
//! a `SET` for the session would reach every client of the server session, so the core sets
//! nothing there. The entry of the pooler can: PgBouncer runs its `connect_query` once on
//! each server session that it opens ([`connect_query_of_a_pooler_entry`]). An error in that
//! query is only logged by PgBouncer, so the core reads what the session has.
//!
//! Only the speed of a statement depends on these settings, never its answer.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, LazyLock};

use super::core_statement_settings;
use super::idle_transaction::SHARED_SERVER_COLUMNS_SQL;

/// The statements that give a session the settings of the core.
const SET_ALL: &str = core_statement_settings!("SET");

/// The one setting of [`SET_ALL`] that does not choose a plan. A role that also other programs
/// use must not have it, because it hides their unqualified names.
const SEARCH_PATH: &str = "search_path";

/// One setting of the core and the value that the core needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CoreSetting {
    name: &'static str,
    value: &'static str,
}

/// Every setting of [`SET_ALL`], in its order. The text of the statements is the one place
/// that holds the names and the values.
static CORE_SETTINGS: LazyLock<Vec<CoreSetting>> = LazyLock::new(|| settings_of(SET_ALL));

/// The settings that `script` sets. Pure.
///
/// Panics when a statement is not `SET <name> = <value>`: `script` is a text of the core.
fn settings_of(script: &'static str) -> Vec<CoreSetting> {
    script
        .split("; ")
        .map(|statement| {
            let (name, value) = statement
                .strip_prefix("SET ")
                .and_then(|setting| setting.split_once(" = "))
                .expect("a statement of the session settings is SET <name> = <value>");
            CoreSetting { name, value }
        })
        .collect()
}

/// The read of a connection that keeps no session, in one unnamed statement: the columns of
/// [`SHARED_SERVER_COLUMNS_SQL`], then the value and the source (`pg_settings.source`) of
/// each setting of the core, as two arrays in the order of [`CORE_SETTINGS`].
pub(super) static READ_SHARED_SERVER_SQL: LazyLock<String> = LazyLock::new(|| {
    let names: Vec<&str> = CORE_SETTINGS.iter().map(|setting| setting.name).collect();
    format!(
        "SELECT {SHARED_SERVER_COLUMNS_SQL}, s.setting_values, s.setting_sources \
         FROM (SELECT pg_catalog.array_agg(current_setting(n.name) ORDER BY n.place) AS setting_values, \
                      pg_catalog.array_agg(p.source ORDER BY n.place) AS setting_sources \
               FROM pg_catalog.unnest('{{{}}}'::text[]) WITH ORDINALITY AS n(name, place) \
               JOIN pg_catalog.pg_settings p ON p.name = n.name) AS s",
        names.join(",")
    )
});

/// A setting of the core that a session has with another value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OtherSetting {
    pub name: &'static str,
    /// The value that the session has.
    pub value: String,
    /// Where the value comes from, in the words of `pg_settings.source`.
    pub source: String,
}

/// Whether a session has the settings of the core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoreSettings {
    /// Each one has the value that the core needs.
    Present,
    /// At least one has another value: here are those, in the order of the core.
    Lacking(Arc<[OtherSetting]>),
}

impl CoreSettings {
    /// The settings of a session whose read gave `values` and `sources`, each in the order of
    /// [`CORE_SETTINGS`]. Pure.
    pub(super) fn of_read(values: Vec<String>, sources: Vec<String>) -> Self {
        let lacking: Vec<OtherSetting> = CORE_SETTINGS
            .iter()
            .zip(values.into_iter().zip(sources))
            .filter(|(wanted, (value, _source))| wanted.value != value)
            .map(|(wanted, (value, source))| OtherSetting {
                name: wanted.name,
                value,
                source,
            })
            .collect();
        match lacking.is_empty() {
            true => Self::Present,
            false => Self::Lacking(lacking.into()),
        }
    }

    /// Every setting that the session has with another value, when a planner setting is among
    /// them. Empty when the planner settings are right: without the search path alone a
    /// function is planned again more often, and no plan is another one. Pure.
    pub fn lacking_for_the_planner(&self) -> &[OtherSetting] {
        match self {
            Self::Lacking(lacking) if lacking.iter().any(|one| one.name != SEARCH_PATH) => lacking,
            Self::Lacking(_) | Self::Present => &[],
        }
    }
}

/// The key and the value for the entry of Perennial in the `[databases]` section of
/// `pgbouncer.ini`: PgBouncer runs the query on each server session that it opens. The value
/// stands in single quotes, because it holds spaces and semicolons. Pure.
pub fn connect_query_of_a_pooler_entry() -> String {
    format!("connect_query='{SET_ALL}'")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a read gives for a session with each value of the core, from the source `session`.
    fn read_of_the_core() -> (Vec<String>, Vec<String>) {
        let values = CORE_SETTINGS
            .iter()
            .map(|setting| setting.value.to_owned())
            .collect();
        (values, vec!["session".to_owned(); CORE_SETTINGS.len()])
    }

    #[test]
    fn the_settings_come_out_of_the_statements_of_a_kept_session() {
        let pairs: Vec<(&str, &str)> = CORE_SETTINGS
            .iter()
            .map(|setting| (setting.name, setting.value))
            .collect();
        assert_eq!(
            pairs,
            [
                ("jit", "off"),
                ("plan_cache_mode", "force_generic_plan"),
                ("enable_seqscan", "off"),
                ("enable_bitmapscan", "off"),
                ("search_path", super::super::PERENNIAL_SEARCH_PATH),
            ]
        );
    }

    #[test]
    fn a_session_with_every_value_of_the_core_lacks_nothing() {
        let (values, sources) = read_of_the_core();
        assert_eq!(
            CoreSettings::of_read(values, sources),
            CoreSettings::Present
        );
    }

    #[test]
    fn a_session_with_another_value_names_the_setting_its_value_and_its_source() {
        let (mut values, mut sources) = read_of_the_core();
        values[0] = "on".to_owned();
        sources[0] = "default".to_owned();
        let lacking = OtherSetting {
            name: "jit",
            value: "on".to_owned(),
            source: "default".to_owned(),
        };
        assert_eq!(
            CoreSettings::of_read(values, sources),
            CoreSettings::Lacking([lacking].into())
        );
    }

    /// The four planner settings can come from the role, which must not have the search path.
    #[test]
    fn a_session_that_lacks_only_the_search_path_lacks_nothing_for_the_planner() {
        let (mut values, sources) = read_of_the_core();
        let path = CORE_SETTINGS
            .iter()
            .position(|setting| setting.name == SEARCH_PATH)
            .expect("the search path is a setting of the core");
        values[path] = "\"$user\", public".to_owned();
        let only_the_path = CoreSettings::of_read(values.clone(), sources.clone());
        assert!(only_the_path.lacking_for_the_planner().is_empty());

        values[0] = "on".to_owned();
        let both = CoreSettings::of_read(values, sources);
        let names: Vec<&str> = both
            .lacking_for_the_planner()
            .iter()
            .map(|one| one.name)
            .collect();
        assert_eq!(names, ["jit", SEARCH_PATH]);
        assert!(CoreSettings::Present.lacking_for_the_planner().is_empty());
    }

    /// PgBouncer reads the value up to the closing quote, so the query holds none.
    #[test]
    fn the_entry_of_the_pooler_holds_the_statements_in_one_pair_of_quotes() {
        let entry = connect_query_of_a_pooler_entry();
        assert_eq!(entry, format!("connect_query='{SET_ALL}'"));
        assert_eq!(entry.matches('\'').count(), 2, "{entry}");
    }
}
