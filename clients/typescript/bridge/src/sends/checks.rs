//! The pure checks of the app config and of the declared error codes of a
//! task, which `Horsies.create` calls on a main thread.
//!
//! - Each check starts no core, opens no connection and reads no clock, so a
//!   task child that runs `Horsies.create` before `cli.run` still lets the
//!   child host shape its process runtime.
//! - Each check gives every refusal as a value, in the core's order. A
//!   refusal never throws.
//! - The app config check also gives what the accepted config resolves to:
//!   the send rules of each send (retention, payload bounds and the priority
//!   of each queue), the producer manifest of its broker settings and of the
//!   schema mode that the caller names (the resolution of the Rust client,
//!   `horsies_core::manifest::producer_manifest`) and the coverage values of its retention
//!   (`CoverageRequest::of_retention`).

use horsies_core::core::config::app_databases::AppDatabases;
use horsies_core::core::config::SessionDatabase as CoreSessionDatabase;
use horsies_core::core::task::crash_rule::CrashRule;
use horsies_core::manifest::{
    core_scheme_url, producer_manifest, DatabaseSettingRefused, SchemaMode,
};
use horsies_core::{
    AppConfig, AppConfigError, CoverageRequest, DeclaredErrorCodes, HorsiesErrorCode,
    RetentionConfig,
};
use napi_derive::napi;

use crate::call::guard::sync_call;
use crate::call::thrown::{Envelope, NativeThrown};
use crate::sends::refusals::{CoreRefusal, RefusalHelp};
use crate::sends::send::{QueuePriorities, SendRules};

/// What the core handle of a producer manifest does with the schema: the
/// three members of the core's `SchemaMode`, with the manifest texts as the
/// JavaScript values (`HorsiesConfig.schemaMode`).
#[napi(string_enum = "UPPER_SNAKE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppSchemaMode {
    /// The first operation that needs the schema applies the migrations and
    /// checks the schema version.
    MigrateAndValidate,
    /// The handle never runs schema statements.
    ObserveOnly,
    /// The handle never runs schema statements and uses no listener.
    AssumeInitialized,
}

impl AppSchemaMode {
    /// The core's mode of this value. Pure.
    const fn core_mode(self) -> SchemaMode {
        match self {
            Self::MigrateAndValidate => SchemaMode::MigrateAndValidate,
            Self::ObserveOnly => SchemaMode::ObserveOnly,
            Self::AssumeInitialized => SchemaMode::AssumeInitialized,
        }
    }
}

/// The values of the coverage pass of a schema install: the history and the
/// heartbeat horizons and the registrable retention periods of the config.
/// `CoreHandle.withInstallCoverage` takes them.
#[napi(object, object_from_js = false)]
#[derive(Clone, Debug, PartialEq)]
pub struct InstallCoverageValues {
    pub history_horizon_days: f64,
    pub heartbeat_horizon_hours: f64,
    /// The registrable periods, in whole days.
    pub declared_period_days: Vec<f64>,
}

/// The outcome of the check of an app config.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "the value becomes a JavaScript object when the call returns, and napi-rs has no conversion of a Box"
)]
pub enum AppConfigCheck {
    Accepted {
        rules: SendRules,
        manifest_json: String,
        install_coverage: InstallCoverageValues,
    },
    Refused {
        refusals: Vec<CoreRefusal>,
    },
}

/// The outcome of the check of a declared error code list.
#[napi(
    discriminant = "kind",
    discriminant_case = "camelCase",
    object_from_js = false
)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeclaredCodesCheck {
    Accepted,
    Refused { refusals: Vec<CoreRefusal> },
}

/// Check the JSON text of the core's `AppConfig`: every rule of
/// `AppConfig::validate`, the manifest bounds of the broker settings and the
/// coverage bounds of the retention. The producer manifest of an accepted
/// config has `schema_mode`. A text that the core's config reader refuses
/// throws `CLIENT_DEFECT` ([`read_app_config`]). Starts nothing.
#[napi(ts_return_type = "NativeEnvelope<AppConfigCheck>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn check_app_config(
    app_config_json: String,
    schema_mode: AppSchemaMode,
) -> Envelope<AppConfigCheck> {
    sync_call("check_app_config", || {
        match read_app_config(&app_config_json) {
            Ok(config) => Envelope::Value(app_config_check(config, schema_mode.core_mode())),
            Err(defect) => Envelope::Thrown(defect),
        }
    })
}

/// The core's `AppConfig` of a config text, or the `CLIENT_DEFECT` of a text
/// that the core's config reader refuses. The package writes the text from
/// a parsed config, in the serde form of each field, so a refused text is a
/// defect of the package, not a refusal of the user's config. Pure.
fn read_app_config(text: &str) -> Result<AppConfig, NativeThrown> {
    serde_json::from_str(text).map_err(|error| NativeThrown::ClientDefect {
        subject: "checkAppConfig".to_owned(),
        rule: format!("the config text reads as the core's AppConfig: {error}"),
    })
}

/// Check a declared error code list with the core's rule
/// (`DeclaredErrorCodes::parse`): one refusal per refused entry, in the
/// order of the list, with `HRS-112`, `HRS-113` or `HRS-212`. Starts nothing.
#[napi(ts_return_type = "NativeEnvelope<DeclaredCodesCheck>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn parse_declared_error_codes(codes: Vec<String>) -> Envelope<DeclaredCodesCheck> {
    sync_call("parse_declared_error_codes", || {
        Envelope::Value(declared_codes_check(&codes))
    })
}

/// The line of `horsies check` that the core prints after the task name, for
/// the crash rule of each task: one line per text of `stored_options`, in the
/// order of the list. Each text is a stored task options text
/// (`TaskOptionsRecord.storedText`); the core reads it as the worker does
/// (`CrashRule::of_stored_options`). Pure: starts nothing.
#[napi(ts_return_type = "NativeEnvelope<string[]>")]
#[allow(
    clippy::needless_pass_by_value,
    reason = "napi-rs passes the arguments of a JavaScript call by value"
)]
pub fn crash_rule_lines(stored_options: Vec<String>) -> Envelope<Vec<String>> {
    sync_call("crash_rule_lines", || {
        Envelope::Value(crash_lines_of(&stored_options))
    })
}

/// The crash rule line of each stored options text. Pure.
fn crash_lines_of(stored_options: &[String]) -> Vec<String> {
    stored_options
        .iter()
        .map(|text| CrashRule::of_stored_options(Some(text)).to_string())
        .collect()
}

/// The check of a declared code list. Pure.
fn declared_codes_check(codes: &[String]) -> DeclaredCodesCheck {
    match DeclaredErrorCodes::parse(codes) {
        Ok(_declared) => DeclaredCodesCheck::Accepted,
        Err(refused) => DeclaredCodesCheck::Refused {
            refusals: refused
                .refusals()
                .iter()
                .map(|refusal| {
                    CoreRefusal::coded(
                        refusal.error_code(),
                        refusal.to_string(),
                        Vec::new(),
                        RefusalHelp::NoHelp,
                    )
                })
                .collect(),
        },
    }
}

/// Whether the coverage bounds of the retention can be checked: they hold
/// only for a retention that `RetentionConfig::validate` accepted.
#[derive(Debug, Clone, PartialEq)]
enum CoverageCheck {
    Covered(InstallCoverageValues),
    Refused(CoreRefusal),
    /// The retention has a refusal of its own; its coverage is not checked.
    NotChecked,
}

impl CoverageCheck {
    fn refusal(self) -> Option<CoreRefusal> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Covered(_) | Self::NotChecked => None,
        }
    }
}

/// The check of an app config, with `schema` as the schema mode of its
/// producer manifest. Pure.
///
/// Order of the refusals: the rules of `AppConfig::validate` in its order,
/// then the manifest bounds of the broker settings, then the coverage
/// bounds of the retention.
fn app_config_check(mut config: AppConfig, schema: SchemaMode) -> AppConfigCheck {
    // The producer manifest writes `postgres://` as `postgresql://`, and the worker start validates the settings
    // from the manifest. Both URLs are compared in that form, so the same refusals hold at create and at start.
    config.database.database_url = core_scheme_url(&config.database.database_url);

    if let CoreSessionDatabase::Separate { url } = &mut config.database.session_database {
        *url = core_scheme_url(url);
    }

    let errors = config.validate();
    let mut refusals: Vec<CoreRefusal> = errors.iter().map(CoreRefusal::of_config_error).collect();
    let manifest = producer_manifest(&config.database, schema, &AppDatabases::none());
    let coverage = match errors
        .iter()
        .any(|error| matches!(error, AppConfigError::InvalidRetention(_)))
    {
        true => CoverageCheck::NotChecked,
        false => coverage_check(&config.retention),
    };
    // `NotChecked` comes only with a retention refusal, so the last arm
    // always holds at least one refusal.
    match (refusals.is_empty(), manifest, coverage) {
        (true, Ok(manifest), CoverageCheck::Covered(install_coverage)) => {
            AppConfigCheck::Accepted {
                rules: SendRules::new(
                    config.retention,
                    config.payload,
                    QueuePriorities::of(config.queue_mode, config.custom_queues),
                    config.idempotency_key_horizon,
                ),
                manifest_json: serde_json::to_string(&manifest).expect(
                    "a producer manifest writes as JSON: every field is a number, a text or a flag",
                ),
                install_coverage,
            }
        }
        (_, manifest, coverage) => {
            refusals.extend(manifest.err().iter().flatten().filter_map(broker_refusal));
            refusals.extend(coverage.refusal());
            assert!(
                !refusals.is_empty(),
                "a refused config check holds a refusal: a socket value that the manifest refuses is a refusal of AppConfig::validate"
            );
            AppConfigCheck::Refused { refusals }
        }
    }
}

/// The coverage values of `retention`, or the refusal of its horizons and
/// periods (`HRS-216`). Pure.
fn coverage_check(retention: &RetentionConfig) -> CoverageCheck {
    match CoverageRequest::of_retention(retention) {
        Ok(_request) => CoverageCheck::Covered(InstallCoverageValues {
            history_horizon_days: f64::from(retention.history_leaf_horizon_days),
            heartbeat_horizon_hours: f64::from(retention.heartbeat_leaf_horizon_hours),
            declared_period_days: retention
                .registrable_periods()
                .into_iter()
                .map(|days| f64::from(days.get()))
                .collect(),
        }),
        Err(refused) => CoverageCheck::Refused(CoreRefusal::coded(
            HorsiesErrorCode::ConfigInvalidRetention,
            format!("invalid retention config: {refused}"),
            vec!["the schema install creates the history leaves of these horizons".to_owned()],
            RefusalHelp::Help {
                line: "use horizons and periods inside the bounds of the history leaves".to_owned(),
            },
        )),
    }
}

/// The refusal of a pool setting outside a manifest bound (`HRS-213`), or
/// nothing for a socket value: `AppConfig::validate` refuses it already.
/// Pure.
fn broker_refusal(refused: &DatabaseSettingRefused) -> Option<CoreRefusal> {
    match refused {
        DatabaseSettingRefused::PoolSize { .. } | DatabaseSettingRefused::MaxOverflow { .. } => {
            Some(CoreRefusal::coded(
                refused.code(),
                format!("invalid database config: {refused}"),
                Vec::new(),
                RefusalHelp::NoHelp,
            ))
        }
        DatabaseSettingRefused::Socket(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENDS_FAILED_LINE: &str = "ends FAILED on a crash; a crash is never retried";

    const NO_POLICY_TEXT: &str = r#"{"retry_policy":null}"#;

    fn policy_text(retry_for: &str, max_retries: u32) -> String {
        format!(
            r#"{{"retry_policy": {{"max_retries": {max_retries}, "intervals_seconds": [1], "backoff_strategy": "exponential", "jitter": false, "retry_for": [{retry_for}]}}}}"#
        )
    }

    #[test]
    fn a_text_with_no_retry_policy_ends_failed_on_a_crash() {
        assert_eq!(
            crash_lines_of(&[NO_POLICY_TEXT.to_owned()]),
            vec![ENDS_FAILED_LINE]
        );
    }

    #[test]
    fn a_policy_that_does_not_list_a_crash_ends_failed_on_a_crash() {
        let text = policy_text(r#""RATE_LIMITED""#, 3);
        assert_eq!(crash_lines_of(&[text]), vec![ENDS_FAILED_LINE]);
    }

    #[test]
    fn a_policy_that_lists_a_crash_retries_up_to_max_retries_plus_one_attempts() {
        let text = policy_text(r#""WORKER_CRASHED""#, 3);
        assert_eq!(
            crash_lines_of(&[text]),
            vec!["retried after a crash, at most 4 attempts"],
        );
    }

    #[test]
    fn each_text_gives_one_line_in_list_order() {
        let retried = policy_text(r#""WORKER_CRASHED""#, 2);
        let lines = crash_lines_of(&[
            NO_POLICY_TEXT.to_owned(),
            retried,
            NO_POLICY_TEXT.to_owned(),
        ]);
        assert_eq!(
            lines,
            vec![
                ENDS_FAILED_LINE,
                "retried after a crash, at most 3 attempts",
                ENDS_FAILED_LINE,
            ],
        );
    }

    #[test]
    fn an_empty_list_gives_no_line() {
        assert!(crash_lines_of(&[]).is_empty());
    }

    /// The JSON text of an app config with `broker` as its broker section.
    fn config_text(broker: &str) -> String {
        format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {broker}}}"#
        )
    }

    const BROKER: &str = r#"{"database_url": "postgres://user:secret@127.0.0.1:55432/horsies"}"#;

    /// The check of a config text that the core's config reader reads, with
    /// the default schema mode of an app.
    fn check_of(text: &str) -> AppConfigCheck {
        app_config_check(
            read_app_config(text).expect("the config text reads"),
            SchemaMode::MigrateAndValidate,
        )
    }

    /// The schema mode of the producer manifest of an accepted check.
    fn manifest_schema_of(check: AppConfigCheck) -> SchemaMode {
        let AppConfigCheck::Accepted { manifest_json, .. } = check else {
            panic!("the config is accepted");
        };
        horsies_core::manifest::parse_producer_manifest(&manifest_json)
            .expect("the manifest reads back")
            .schema
    }

    fn refusals_of(check: AppConfigCheck) -> Vec<CoreRefusal> {
        match check {
            AppConfigCheck::Refused { refusals } => refusals,
            AppConfigCheck::Accepted { .. } => panic!("the config is refused"),
        }
    }

    #[test]
    fn a_config_with_only_a_database_url_is_accepted_with_the_core_defaults() {
        let AppConfigCheck::Accepted {
            manifest_json,
            install_coverage,
            ..
        } = check_of(&config_text(BROKER))
        else {
            panic!("a config with a database URL is accepted");
        };
        let manifest = horsies_core::manifest::parse_producer_manifest(&manifest_json)
            .expect("the manifest reads back");
        assert_eq!(
            manifest.database.database_url.expose(),
            "postgresql://user:secret@127.0.0.1:55432/horsies"
        );
        assert_eq!(manifest.schema, SchemaMode::MigrateAndValidate);
        let defaults = RetentionConfig::default();
        assert_eq!(
            install_coverage.history_horizon_days,
            f64::from(defaults.history_leaf_horizon_days)
        );
    }

    #[test]
    fn the_producer_manifest_has_the_schema_mode_that_the_caller_names() {
        for (mode, core) in [
            (
                AppSchemaMode::MigrateAndValidate,
                SchemaMode::MigrateAndValidate,
            ),
            (AppSchemaMode::ObserveOnly, SchemaMode::ObserveOnly),
            (
                AppSchemaMode::AssumeInitialized,
                SchemaMode::AssumeInitialized,
            ),
        ] {
            let config = read_app_config(&config_text(BROKER)).expect("the config text reads");
            assert_eq!(
                manifest_schema_of(app_config_check(config, mode.core_mode())),
                core
            );
        }
    }

    #[test]
    fn a_text_that_the_config_reader_refuses_is_a_client_defect() {
        let Err(NativeThrown::ClientDefect { subject, rule }) = read_app_config(&format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {BROKER}, "unknown_key": 1}}"#
        )) else {
            panic!("a text with an unknown key is a client defect");
        };
        assert_eq!(subject, "checkAppConfig");
        assert!(
            rule.starts_with("the config text reads as the core's AppConfig: "),
            "{rule}"
        );
    }

    #[test]
    fn a_rule_of_the_core_validation_is_refused_with_its_catalog_code() {
        let text = format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {BROKER}, "queue_mode": "custom"}}"#
        );
        let refusals = refusals_of(check_of(&text));
        assert_eq!(refusals[0].code, "HRS-200");
    }

    #[test]
    fn a_session_url_equal_to_the_main_url_after_the_scheme_rewrite_is_refused_at_the_check() {
        for (database, session) in [
            (
                "postgres://127.0.0.1:6432/horsies",
                "postgresql://127.0.0.1:6432/horsies",
            ),
            (
                "postgresql://127.0.0.1:6432/horsies",
                "postgres://127.0.0.1:6432/horsies",
            ),
            (
                "postgres://127.0.0.1:6432/horsies",
                "postgres://127.0.0.1:6432/horsies",
            ),
            (
                "postgresql://127.0.0.1:6432/horsies",
                "postgresql://127.0.0.1:6432/horsies",
            ),
        ] {
            let text = format!(
                r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {{"database_url": "{database}", "session_database": {{"kind": "SEPARATE", "url": "{session}"}}, "pgbouncer_transaction_mode": true}}}}"#
            );
            let refusals = refusals_of(check_of(&text));
            assert_eq!(refusals.len(), 1, "{database} {session}: {refusals:?}");
            assert!(
                refusals[0]
                    .message
                    .contains("must not use the transaction-pool URL"),
                "{:?}",
                refusals[0]
            );
        }
    }

    #[test]
    fn two_urls_of_different_hosts_are_accepted_in_transaction_mode() {
        let text = r#"{"database_outage_tolerance": {"kind": "none"}, "idempotency_key_horizon_micros": 86400000000, "database": {"database_url": "postgres://127.0.0.1:6432/horsies", "session_database": {"kind": "SEPARATE", "url": "postgresql://127.0.0.1:5432/horsies"}, "pgbouncer_transaction_mode": true}}"#;
        assert!(matches!(check_of(text), AppConfigCheck::Accepted { .. }));
    }

    #[test]
    fn a_payload_rule_is_refused_with_hrs_227() {
        let text = format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {BROKER}, "payload": {{"warn_bytes": 0}}}}"#
        );
        let refusals = refusals_of(check_of(&text));
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(refusals[0].code, "HRS-227");
        assert!(
            refusals[0].message.contains("payload.warn_bytes"),
            "{}",
            refusals[0].message
        );
    }

    #[test]
    fn a_pool_size_or_overflow_above_the_manifest_bound_is_refused_with_hrs_213() {
        for (setting, field) in [
            (r#""pool_size": 10001"#, "database.pool_size"),
            (r#""max_overflow": 10001"#, "database.max_overflow"),
        ] {
            let broker =
                format!(r#"{{"database_url": "postgresql://127.0.0.1/horsies", {setting}}}"#);
            let refusals = refusals_of(check_of(&config_text(&broker)));
            let pool = refusals
                .iter()
                .find(|refusal| refusal.message.contains(field))
                .unwrap_or_else(|| panic!("{field} is refused: {refusals:?}"));
            assert_eq!(pool.code, "HRS-213");
            assert_eq!(pool.help, RefusalHelp::NoHelp);
            assert!(
                pool.message.starts_with("invalid database config: "),
                "{}",
                pool.message
            );
            assert!(pool.message.contains(field), "{}", pool.message);
        }
    }

    /// `AppConfig::validate` refuses a socket value outside its bound; the
    /// manifest refusal of the same value is dropped, so the caller gets one
    /// refusal.
    #[test]
    fn a_socket_value_outside_its_bound_is_refused_once() {
        let broker = r#"{"database_url": "postgresql://127.0.0.1/horsies", "tcp_keepalives": {"kind": "ON", "idle_seconds": 0, "interval_seconds": 10, "probes": 3}}"#;
        let refusals = refusals_of(check_of(&config_text(broker)));
        let socket: Vec<&CoreRefusal> = refusals
            .iter()
            .filter(|refusal| refusal.message.contains("tcp_keepalives.idle_seconds"))
            .collect();
        assert_eq!(socket.len(), 1, "{refusals:?}");
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(socket[0].code, "HRS-215");
    }

    #[test]
    fn a_pool_size_and_an_overflow_above_the_bounds_are_two_refusals() {
        let broker = r#"{"database_url": "postgresql://127.0.0.1/horsies", "pool_size": 10001, "max_overflow": 10001}"#;
        let refusals = refusals_of(check_of(&config_text(broker)));
        let pool: Vec<&str> = refusals
            .iter()
            .filter(|refusal| refusal.code == "HRS-213")
            .map(|refusal| refusal.message.as_str())
            .collect();
        assert_eq!(pool.len(), 2, "{refusals:?}");
        assert!(pool[0].contains("database.pool_size"), "{}", pool[0]);
        assert!(pool[1].contains("database.max_overflow"), "{}", pool[1]);
    }

    #[test]
    fn a_horizon_that_the_coverage_bounds_refuse_is_hrs_216_with_its_help() {
        let retention = RetentionConfig {
            history_leaf_horizon_days: 1,
            ..RetentionConfig::default()
        };
        let CoverageCheck::Refused(refusal) = coverage_check(&retention) else {
            panic!("a horizon of one day is below the coverage bound");
        };
        assert_eq!(refusal.code, "HRS-216");
        assert!(
            refusal.message.starts_with("invalid retention config: "),
            "{}",
            refusal.message
        );
        assert!(matches!(refusal.help, RefusalHelp::Help { .. }));
    }

    /// The same horizon in a config: the retention rule refuses it, and the
    /// coverage is not checked, so the config has one refusal, not two.
    #[test]
    fn a_retention_refusal_leaves_the_coverage_not_checked() {
        let text = format!(
            r#"{{"database_outage_tolerance": {{"kind": "none"}}, "idempotency_key_horizon_micros": 86400000000, "database": {BROKER}, "retention": {{"history_leaf_horizon_days": 1}}}}"#
        );
        let refusals = refusals_of(check_of(&text));
        assert_eq!(refusals.len(), 1, "{refusals:?}");
        assert_eq!(refusals[0].code, "HRS-216");
    }

    #[test]
    fn a_declared_code_list_with_a_built_in_name_is_refused_with_hrs_212() {
        let check = declared_codes_check(&["TASK_TIMEOUT".to_owned()]);
        let DeclaredCodesCheck::Refused { refusals } = check else {
            panic!("a built-in name is refused");
        };
        assert_eq!(refusals[0].code, "HRS-212");
        assert_eq!(refusals[0].help, RefusalHelp::NoHelp);
    }

    #[test]
    fn a_repeated_declared_code_is_refused_with_hrs_113_and_a_bad_text_with_hrs_112() {
        let check = declared_codes_check(&[
            "CARD_DECLINED".to_owned(),
            "CARD_DECLINED".to_owned(),
            "lower_case".to_owned(),
        ]);
        let DeclaredCodesCheck::Refused { refusals } = check else {
            panic!("a repeat and a bad text are refused");
        };
        let codes: Vec<String> = refusals.into_iter().map(|refusal| refusal.code).collect();
        assert_eq!(codes, vec!["HRS-113".to_owned(), "HRS-112".to_owned()]);
    }

    #[test]
    fn a_declared_code_list_that_holds_each_rule_is_accepted() {
        assert_eq!(
            declared_codes_check(&["CARD_DECLINED".to_owned(), "PROVIDER_DOWN".to_owned()]),
            DeclaredCodesCheck::Accepted
        );
        assert_eq!(declared_codes_check(&[]), DeclaredCodesCheck::Accepted);
    }
}
