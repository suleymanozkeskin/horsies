//! The worker manifests of the tests.

use crate::worker_manifest::{parse_worker_manifest, WorkerManifest};
use serde_json::{json, Value};

/// A profile with every setting of every kind of child.
pub(crate) fn full_profile() -> Value {
    json!({
        "isolated": {
            "kind": "CHILDREN",
            "count": 2,
            "recycle": {
                "after": {"kind": "TASKS", "tasks": 50},
                "above": {"kind": "BYTES", "bytes": 536870912}
            },
            "pool": {"min_size": 0, "max_size": 3, "pre_ping": true}
        },
        "shared_async": {
            "kind": "CHILDREN",
            "count": 1,
            "seats": 20,
            "recycle": {
                "after": {"kind": "NO_LIMIT"},
                "above": {"kind": "NO_LIMIT"}
            },
            "pool": {"min_size": 1, "max_size": {"kind": "FROM_SEATS"}, "pre_ping": false},
            "executor": {"kind": "THREADS", "threads": 4},
            "max_drain_time_micros": 15_000_000,
            "database_step_connections": 0
        },
        "shared_thread": {"kind": "NO_CHILDREN"},
        "pool": {"max_size": {"kind": "FROM_SEATS"}},
        "claim": {
            "per_queue_per_pass": {"kind": "TASKS", "tasks": 5},
            "claimed_per_worker": {"kind": "NO_LIMIT"}
        },
        "drain_timeout_micros": 1_500_000,
        "preload": "NO_PRELOAD",
        "parent_cpu": "SHARED"
    })
}

pub(crate) fn manifest(profiles: &Value, request: &Value) -> Value {
    json!({
        "manifest_version": 1,
        "database": {
            "database_url": "postgresql://user:secret@localhost:5432/db",
            "session_database": {"kind": "SAME_AS_DATABASE_URL"},
            "pool_pre_ping": true,
            "worker_pool_pre_ping": false,
            "pool_timeout_micros": 30_000_000,
            "pool_recycle": {"kind": "AFTER_MICROSECONDS", "microseconds": 1_800_000_000},
            "pool_idle_close": {"kind": "AFTER_MICROSECONDS", "microseconds": 600_000_000},
            "echo": false,
            "tcp_keepalives": {
                "kind": "ON",
                "idle_seconds": 30,
                "interval_seconds": 10,
                "probes": 3
            },
            "tcp_user_timeout": {"kind": "AFTER", "microseconds": 30000000}
        },
        "send": {
            "retain_rerun_input_default": true
        },
        "profiles": profiles,
        "profile": request,
        "metrics_endpoint": {"kind": "NO_METRICS_ENDPOINT"},
        "claim": {
            "queues": {
                "kind": "CUSTOM",
                "queues": [
                    {"name": "high", "priority": 1, "max_concurrency": {"kind": "TASKS", "tasks": 3}},
                    {"name": "low", "priority": 100, "max_concurrency": {"kind": "NO_LIMIT"}}
                ]
            },
            "prefetch_buffer": 0,
            "claim_lease": {"kind": "WORKER_DEFAULT"},
            "max_claim_renew_age_micros": 180_000_000,
            "cluster_wide_cap": {"kind": "TASKS", "tasks": 20}
        },
        "recovery": recovery_section(),
        "retention": retention_section(),
        "payload": {
            "warn_bytes": {"kind": "BYTES", "bytes": 1_048_576},
            "reject_bytes": {"kind": "NO_LIMIT"}
        },
        "idempotency_key_horizon": 86_400_000_000_u64,
        "handlers": {"kind": "NO_HANDLERS"},
        "worker_ended_spans": {"kind": "NO_SPANS"},
        "child_launch": {
            "command": {
                "program": "/usr/bin/python3",
                "args": ["-X", "dev", "-m", "perennial.core.worker.child_main"]
            },
            "preload": {
                "kind": "COMMAND",
                "command": {
                    "program": "/usr/bin/python3",
                    "args": ["-X", "dev", "-m", "perennial.core.worker.preload_main"]
                }
            },
            "program": {
                "kind": "PYTHON",
                "app_locator": "app.main:app",
                "imports": ["app.tasks"],
                "sys_path_roots": ["/srv/app"],
                "parent_sys_path": ["/srv/app", "/usr/lib/python3.13"],
                "parent_argv": ["perennial", "worker", "app.main:app", "--profile", "batch"]
            },
            "log_level": "INFO",
            "start_hook": {"kind": "NO_START_HOOK"}
        },
        "app_databases": {},
        "scheduler": {"kind": "NO_SCHEDULER"}
    })
}

/// A recovery section with a value of its own in every field.
pub(crate) fn recovery_section() -> Value {
    json!({
        "beat_interval_micros": 20_000_000,
        "self_stop_after_micros": 120_000_000,
        "liveness_margin_micros": 30_000_000,
        "claim_lease_micros": 60_000_000,
        "shutdown_wait_limit_micros": 300_000_000,
        "wake_up_crash_limit": {"kind": "LIMIT", "limit": 5},
        "wake_up_time_limit_micros": 60_000_000,
        "wake_up_time_slice_micros": 10_000_000,
        "wake_up_linger_micros": 2_000_000,
        "check_interval_micros": 30_000_000,
        "worker_state_snapshot_interval_micros": 15_000_000
    })
}

/// A retention section with a value of its own in every field.
pub(crate) fn retention_section() -> Value {
    json!({
        "worker_snapshot_days": 7,
        "incident_record_days": 30,
        "request_record_days": 1,
        "retention_periods": [7, 90],
        "queue_retention": {
            "high": {"kind": "DAYS", "days": 14},
            "low": {"kind": "FOREVER"}
        }
    })
}

pub(crate) fn named(name: &str) -> Value {
    json!({"kind": "NAMED", "name": name})
}

pub(crate) fn parsed(document: &Value) -> WorkerManifest {
    parse_worker_manifest(&document.to_string())
        .unwrap_or_else(|refused| panic!("the manifest parses: {refused}"))
}
