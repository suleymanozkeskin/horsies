//! Parse Python configuration dicts into `perennial_core::client` boundary structs.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use perennial_core::check::{DefinitionSite, SourceLocation};
use perennial_core::client::{
    AppDatabaseManifest, ChildLaunchSettings, ChildProcessStartSettings, ClientConfigData,
    ConfigSites, DatabaseSettings, DatabaseStepConnectionsSetting, ExitDrain,
    IsolatedProcessesSettings, LogFormat, MetricsEndpoint, NamedSite, OtlpEndpoint,
    OtlpEndpointText, OutboxSchema, ParentCpu, PreloadImports, PreloadSettings, ProcessExit,
    RecycleAboveMemory, RecycleAfterCount, RecycleSettings, RelayPollEveryMicros,
    RelayWakeManifest, SchedulerSettings, SendsAndStarts, SessionConnection, SharedProcessSettings,
    SharedProcessesSettings, TelemetrySettings, WorkerChoice, WorkerSettings,
    WorkflowPolicySettings,
};
use perennial_core::db::IdleClose;
use perennial_core::host::{AppCodec, ChildCommand};
use perennial_core::manifest::core_database_url;
use perennial_core::telemetry::listen::{ListenHost, ListenPort};
use perennial_core::worker_manifest::{ChildProgram, WorkerLogLevel};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyDict, PyList};

use crate::logging::drain_before_exit;

/// Parse a Python config dict into `ClientConfigData`.
pub fn parse_client_config(
    config: &Bound<'_, PyDict>,
    codec: AppCodec,
) -> PyResult<ClientConfigData> {
    let database = parse_database_settings(&req_dict(config, "database")?)?;
    let app_databases = parse_app_databases(&req_dict(config, "app_databases")?)?;
    let worker = match opt_dict(config, "worker")? {
        Some(w) => WorkerChoice::Worker(Box::new(parse_worker_settings(&w)?)),
        None => WorkerChoice::NoWorker,
    };
    let scheduler = parse_scheduler_settings(opt_dict(config, "scheduler")?.as_ref())?;
    let telemetry = parse_telemetry_settings(&req_dict(config, "telemetry")?)?;
    let sends_and_starts = match req_bool(config, "sends_and_starts_allowed")? {
        true => SendsAndStarts::Allowed,
        false => SendsAndStarts::TurnedOff,
    };
    Ok(ClientConfigData {
        database,
        app_databases,
        worker,
        scheduler,
        telemetry,
        codec,
        sends_and_starts,
        // A worker that stops itself logs why, then ends the process: the
        // record reaches its output before the exit.
        process_exit: ProcessExit::Immediate(ExitDrain::WithHost(Arc::new(drain_before_exit))),
        give_up_after: match opt_u64(config, "give_up_after_micros")? {
            Some(microseconds) => perennial_core::client::GiveUpAfter::from_micros(microseconds),
            None => perennial_core::client::GiveUpAfter::default(),
        },
        sites: parse_config_sites(opt_dict(config, "sites")?.as_ref())?,
    })
}

fn parse_config_sites(dict: Option<&Bound<'_, PyDict>>) -> PyResult<ConfigSites> {
    let Some(dict) = dict else {
        return Ok(ConfigSites::not_captured());
    };
    let mut app_databases = Vec::new();
    if let Some(entries) = opt_dict(dict, "app_databases")? {
        for (key, value) in entries.iter() {
            let name: String = key
                .extract()
                .map_err(|_| PyValueError::new_err("app_database site name must be a string"))?;
            app_databases.push(NamedSite {
                name,
                site: parse_site_value(&value)?,
            });
        }
    }
    Ok(ConfigSites {
        database: parse_optional_site(dict, "database")?,
        worker: parse_optional_site(dict, "worker")?,
        scheduler: parse_optional_site(dict, "scheduler")?,
        telemetry: parse_optional_site(dict, "telemetry")?,
        codec: parse_optional_site(dict, "codec")?,
        app_databases,
    })
}

/// Parse a source-site dict (`file`, `line`, `column`) or `None` into a
/// [`DefinitionSite`].
pub(crate) fn parse_site_value(value: &Bound<'_, PyAny>) -> PyResult<DefinitionSite> {
    if value.is_none() {
        return Ok(DefinitionSite::NotCaptured);
    }
    let dict = value
        .cast::<PyDict>()
        .map_err(|_| PyValueError::new_err("a source site must be a dict or None"))?;
    let file = req_str(dict, "file")?;
    let line = req_u32(dict, "line")?;
    let column = req_u32(dict, "column")?;
    let source = SourceLocation::new(&file, line, column)
        .map_err(|err| PyValueError::new_err(format!("invalid source location: {err}")))?;
    Ok(DefinitionSite::Captured(source))
}

/// Parse the optional site key `key` of `dict`.
pub(crate) fn parse_optional_site(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<DefinitionSite> {
    match dict.get_item(key)? {
        None => Ok(DefinitionSite::NotCaptured),
        Some(value) => parse_site_value(&value),
    }
}

/// Parse the optional list of sites `key` of `dict`, one for each entry of
/// the list `values`; an absent list gives not-captured sites.
pub(crate) fn parse_sites_aligned(
    dict: &Bound<'_, PyDict>,
    key: &str,
    expected: usize,
) -> PyResult<Vec<DefinitionSite>> {
    let Some(list) = opt_list(dict, key)? else {
        return Ok(vec![DefinitionSite::NotCaptured; expected]);
    };
    if list.len() != expected {
        return Err(PyValueError::new_err(format!(
            "key {key:?} has {} sites for {expected} entries",
            list.len()
        )));
    }
    let mut sites = Vec::with_capacity(expected);
    for item in list.iter() {
        sites.push(parse_site_value(&item)?);
    }
    Ok(sites)
}

fn opt_list<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Option<Bound<'py, PyList>>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(value) if value.is_none() => Ok(None),
        Some(value) => value
            .cast_into::<PyList>()
            .map(Some)
            .map_err(|_| PyValueError::new_err(format!("key {key:?} must be a list or None"))),
    }
}

/// Parse a Python database dict into `DatabaseSettings`.
pub fn parse_database_settings(dict: &Bound<'_, PyDict>) -> PyResult<DatabaseSettings> {
    let url = core_database_url(&req_str(dict, "url")?);
    let session = match opt_str(dict, "pooler_session_url")? {
        Some(session_url) => SessionConnection::PoolerSessionUrl(core_database_url(&session_url)),
        None => SessionConnection::SameAsDatabaseUrl,
    };
    let log_statements = match dict.get_item("log_statements")? {
        None => false,
        Some(value) if value.is_none() => false,
        Some(value) => value.extract()?,
    };
    Ok(DatabaseSettings {
        url,
        session,
        pool_size: req_u32(dict, "pool_size")?,
        acquire_timeout: micros_duration(req_u64(dict, "acquire_timeout_us")?),
        recycle_after: micros_duration(req_u64(dict, "recycle_after_us")?),
        close_idle_after: parse_idle_close(&req_dict(dict, "close_idle_after")?)?,
        tcp_user_timeout: micros_duration(req_u64(dict, "tcp_user_timeout_us")?),
        log_statements,
    })
}

/// When a pool closes an idle connection.
fn parse_idle_close(dict: &Bound<'_, PyDict>) -> PyResult<IdleClose> {
    match req_str(dict, "kind")?.as_str() {
        "NEVER" => Ok(IdleClose::Never),
        "AFTER" => Ok(IdleClose::After(micros_duration(req_u64(dict, "wait_us")?))),
        other => Err(PyValueError::new_err(format!(
            "unknown close_idle_after kind {other:?}"
        ))),
    }
}

/// The app databases as the app declares them. The check of the core refuses
/// a name, a URL or a count outside its rule.
fn parse_app_databases(
    dict: &Bound<'_, PyDict>,
) -> PyResult<BTreeMap<String, AppDatabaseManifest>> {
    let mut entries: BTreeMap<String, AppDatabaseManifest> = BTreeMap::new();
    for (k, v) in dict.iter() {
        let name: String = k.extract()?;
        let entry_dict = v
            .cast::<PyDict>()
            .map_err(|_| PyValueError::new_err(format!("app_databases[{name}] must be a dict")))?;
        let entry = parse_app_database_entry(&name, entry_dict)?;
        let _prev = entries.insert(name, entry);
    }
    Ok(entries)
}

fn parse_app_database_entry(name: &str, dict: &Bound<'_, PyDict>) -> PyResult<AppDatabaseManifest> {
    match req_str(dict, "kind")?.as_str() {
        "SAME_AS_ENGINE_DATABASE" => Ok(AppDatabaseManifest::SameAsEngineDatabase),
        "SEPARATE" => {
            let database_url = core_database_url(&req_str(dict, "url")?);
            let schema_text = req_str(dict, "schema")?;
            let schema = OutboxSchema::parse(&schema_text).map_err(|err| {
                PyValueError::new_err(format!("app_databases[{name}].schema: {err}"))
            })?;
            let relay_wake = parse_relay_wake(&req_dict(dict, "relay_wake")?)?;
            Ok(AppDatabaseManifest::Separate {
                database_url,
                schema,
                relay_wake,
            })
        }
        other => Err(PyValueError::new_err(format!(
            "unknown app_database kind {other:?} for {name}"
        ))),
    }
}

fn parse_relay_wake(dict: &Bound<'_, PyDict>) -> PyResult<RelayWakeManifest> {
    match req_str(dict, "kind")?.as_str() {
        "LISTEN_ON_DATABASE_URL" => Ok(RelayWakeManifest::ListenOnDatabaseUrl),
        "LISTEN_ON_SESSION_URL" => Ok(RelayWakeManifest::ListenOnSessionUrl {
            session_url: core_database_url(&req_str(dict, "session_url")?),
        }),
        "POLL" => {
            let micros = req_u64(dict, "every_micros")?;
            let every_micros = RelayPollEveryMicros::try_from(micros)
                .map_err(|err| PyValueError::new_err(format!("relay poll every_micros: {err}")))?;
            Ok(RelayWakeManifest::Poll { every_micros })
        }
        other => Err(PyValueError::new_err(format!(
            "unknown relay_wake kind {other:?}"
        ))),
    }
}

fn parse_worker_settings(dict: &Bound<'_, PyDict>) -> PyResult<WorkerSettings> {
    let name = req_str(dict, "name")?;
    let launch = parse_child_launch(&req_dict(dict, "launch")?)?;
    let mut settings = WorkerSettings::with_defaults(name, launch);
    settings.isolated = parse_isolated(opt_dict(dict, "isolated")?.as_ref())?;
    settings.shared_async = parse_shared(opt_dict(dict, "shared_async")?.as_ref())?;
    settings.shared_thread = parse_shared(opt_dict(dict, "shared_thread")?.as_ref())?;
    settings.workflows = parse_workflow_policy(opt_dict(dict, "workflows")?.as_ref())?;
    settings.prefetch_buffer = req_u32(dict, "prefetch_buffer")?;
    settings.child_process_start = match opt_u64(dict, "child_process_start_timeout_us")? {
        Some(us) => ChildProcessStartSettings::Within(micros_duration(us)),
        None => ChildProcessStartSettings::NoStart,
    };
    settings.claim_lease = micros_duration(req_u64(dict, "claim_lease_us")?);
    settings.beat_interval = micros_duration(req_u64(dict, "beat_interval_us")?);
    settings.self_stop_after = micros_duration(req_u64(dict, "self_stop_after_us")?);
    settings.liveness_margin = micros_duration(req_u64(dict, "liveness_margin_us")?);
    settings.shutdown_wait_limit = micros_duration(req_u64(dict, "shutdown_wait_limit_us")?);
    let parent_cpu_text = req_str(dict, "parent_cpu")?;
    settings.parent_cpu = match parent_cpu_text.as_str() {
        "SHARED" => ParentCpu::Shared,
        "OWN_CORE" => ParentCpu::OwnCore,
        other => {
            return Err(PyValueError::new_err(format!(
                "invalid parent_cpu {other:?}: expected 'SHARED' or 'OWN_CORE'"
            )))
        }
    };
    Ok(settings)
}

fn parse_isolated(dict: Option<&Bound<'_, PyDict>>) -> PyResult<IsolatedProcessesSettings> {
    let Some(dict) = dict else {
        return Ok(IsolatedProcessesSettings::NoProcesses);
    };
    Ok(IsolatedProcessesSettings::Processes {
        count: req_u32(dict, "count")?,
        recycle: parse_recycle(dict)?,
    })
}

fn parse_shared(dict: Option<&Bound<'_, PyDict>>) -> PyResult<SharedProcessesSettings> {
    let Some(dict) = dict else {
        return Ok(SharedProcessesSettings::NoProcesses);
    };
    Ok(SharedProcessesSettings::Processes(SharedProcessSettings {
        count: req_u32(dict, "count")?,
        seats_per_process: req_u32(dict, "seats_per_process")?,
        max_drain_time: micros_duration(req_u64(dict, "max_drain_time_us")?),
        database_step_connections: match opt_u32(dict, "database_step_connections")? {
            Some(connections) => DatabaseStepConnectionsSetting::PerProcess(connections),
            None => DatabaseStepConnectionsSetting::FromDefinitions,
        },
        recycle: parse_recycle(dict)?,
    }))
}

fn parse_recycle(dict: &Bound<'_, PyDict>) -> PyResult<RecycleSettings> {
    let after_count = match opt_u32(dict, "recycle_after_count")? {
        Some(n) => RecycleAfterCount::Attempts(n),
        None => RecycleAfterCount::NoLimit,
    };
    let above_memory = match opt_u64(dict, "recycle_above_memory_bytes")? {
        Some(bytes) => RecycleAboveMemory::Bytes(bytes),
        None => RecycleAboveMemory::NoLimit,
    };
    Ok(RecycleSettings {
        after_count,
        above_memory,
    })
}

fn parse_workflow_policy(dict: Option<&Bound<'_, PyDict>>) -> PyResult<WorkflowPolicySettings> {
    let Some(dict) = dict else {
        return Ok(WorkflowPolicySettings::NoPolicy);
    };
    Ok(WorkflowPolicySettings::Policy {
        wake_up_crash_limit: req_u32(dict, "wake_up_crash_limit")?,
        wake_up_time_limit: micros_duration(req_u64(dict, "wake_up_time_limit_us")?),
        wake_up_time_slice: micros_duration(req_u64(dict, "wake_up_time_slice_us")?),
        linger: micros_duration(req_u64(dict, "linger_us")?),
    })
}

fn parse_child_launch(dict: &Bound<'_, PyDict>) -> PyResult<ChildLaunchSettings> {
    let command = parse_command(&req_dict(dict, "command")?)?;
    let preload = match opt_dict(dict, "preload")? {
        None => PreloadSettings::NoPreload,
        Some(p) => {
            let imports = match req_str(&p, "imports")?.as_str() {
                "LIBRARY" => PreloadImports::Library,
                "APP" => PreloadImports::App,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown preload imports {other:?}"
                    )))
                }
            };
            PreloadSettings::Preload {
                imports,
                command: parse_command(&req_dict(&p, "command")?)?,
            }
        }
    };
    let log_level = match req_str(dict, "log_level")?.as_str() {
        "DEBUG" => WorkerLogLevel::Debug,
        "INFO" => WorkerLogLevel::Info,
        "WARNING" => WorkerLogLevel::Warning,
        "ERROR" => WorkerLogLevel::Error,
        "CRITICAL" => WorkerLogLevel::Critical,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown worker log_level {other:?}"
            )))
        }
    };
    Ok(ChildLaunchSettings {
        command,
        program: ChildProgram::Host,
        preload,
        log_level,
    })
}

/// The command of a child: the program and its arguments as the operating
/// system reads them. A `str` is read as an OS string (`os.fsencode`): a part
/// that holds bytes that are not UTF-8 (a path that Python decoded with
/// `surrogateescape`) reaches the check, which refuses it with
/// `TEXT_NOT_UTF8`.
///
/// Errors: `ValueError` for a dict that is not shaped as the wire form; a
/// `TypeError` of the interpreter for a part that is not a `str`.
fn parse_command(dict: &Bound<'_, PyDict>) -> PyResult<ChildCommand> {
    let program: PathBuf = req_item(dict, "program")?.extract()?;
    let args_list = req_list(dict, "args")?;
    let mut args = Vec::with_capacity(args_list.len());
    for item in args_list.iter() {
        args.push(item.extract::<OsString>()?);
    }
    Ok(ChildCommand { program, args })
}

fn parse_scheduler_settings(dict: Option<&Bound<'_, PyDict>>) -> PyResult<SchedulerSettings> {
    let Some(dict) = dict else {
        return Ok(SchedulerSettings::NoScheduler);
    };
    Ok(SchedulerSettings::RunScheduler {
        check_interval: micros_duration(req_u64(dict, "check_interval_us")?),
    })
}

fn parse_telemetry_settings(dict: &Bound<'_, PyDict>) -> PyResult<TelemetrySettings> {
    let logs = match req_str(dict, "logs")?.as_str() {
        "TEXT" => LogFormat::Text,
        "JSON" => LogFormat::Json,
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown logs format {other:?}"
            )))
        }
    };
    let metrics = match opt_dict(dict, "metrics")? {
        None => MetricsEndpoint::NoMetricsEndpoint,
        Some(endpoint) => MetricsEndpoint::ListenAddress {
            host: ListenHost::try_from(req_str(&endpoint, "host")?)
                .map_err(|err| PyValueError::new_err(format!("metrics.host: {err}")))?,
            port: ListenPort::try_from(req_u32(&endpoint, "port")?)
                .map_err(|err| PyValueError::new_err(format!("metrics.port: {err}")))?,
        },
    };
    let otlp_trace = match opt_str(dict, "otlp_trace")? {
        None => OtlpEndpoint::Off,
        Some(text) => OtlpEndpoint::Endpoint(
            OtlpEndpointText::new(text)
                .map_err(|err| PyValueError::new_err(format!("otlp_trace: {err}")))?,
        ),
    };
    Ok(TelemetrySettings {
        logs,
        metrics,
        otlp_trace,
    })
}

pub(crate) fn micros_duration(us: u64) -> Duration {
    Duration::from_micros(us)
}

pub(crate) fn req_item<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Bound<'py, PyAny>> {
    dict.get_item(key)?
        .ok_or_else(|| PyValueError::new_err(format!("missing required key {key:?}")))
}

pub(crate) fn req_dict<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Bound<'py, PyDict>> {
    req_item(dict, key)?
        .cast_into::<PyDict>()
        .map_err(|_| PyValueError::new_err(format!("key {key:?} must be a dict")))
}

pub(crate) fn opt_dict<'py>(
    dict: &Bound<'py, PyDict>,
    key: &str,
) -> PyResult<Option<Bound<'py, PyDict>>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v
            .cast_into::<PyDict>()
            .map(Some)
            .map_err(|_| PyValueError::new_err(format!("key {key:?} must be a dict or None"))),
    }
}

pub(crate) fn req_list<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Bound<'py, PyList>> {
    req_item(dict, key)?
        .cast_into::<PyList>()
        .map_err(|_| PyValueError::new_err(format!("key {key:?} must be a list")))
}

pub(crate) fn req_str(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<String> {
    req_item(dict, key)?.extract()
}

pub(crate) fn opt_str(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<String>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v.extract().map(Some),
    }
}

pub(crate) fn req_bool(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<bool> {
    req_item(dict, key)?.extract()
}

pub(crate) fn req_u32(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<u32> {
    req_item(dict, key)?.extract()
}

pub(crate) fn opt_u32(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<u32>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v.extract().map(Some),
    }
}

pub(crate) fn req_u64(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<u64> {
    req_item(dict, key)?.extract()
}

pub(crate) fn opt_u64(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<u64>> {
    match dict.get_item(key)? {
        None => Ok(None),
        Some(v) if v.is_none() => Ok(None),
        Some(v) => v.extract().map(Some),
    }
}
