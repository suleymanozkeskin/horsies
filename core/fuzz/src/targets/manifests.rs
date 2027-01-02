//! The producer, worker, scheduler and worker-profile manifest parsers: no
//! panic and a typed refusal for every input.

use perennial_core_model::manifest::parse_producer_manifest;
use perennial_core_model::scheduler_manifest::parse_scheduler_manifest;
use perennial_core_model::worker_manifest::{parse_worker_manifest, parse_worker_profiles};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "manifests",
    check,
    tokens: &[
        b"\"manifest_version\":1",
        b"\"database\"",
        b"\"database_url\":\"postgresql://user:secret@localhost:5432/db\"",
        b"\"session_database\":{\"kind\":\"SAME_AS_DATABASE_URL\"}",
        b"\"pool_pre_ping\":true",
        b"\"pool_size\":30",
        b"\"max_overflow\":30",
        b"\"pool_timeout_micros\":30000000",
        b"\"pool_recycle\":{\"kind\":\"AFTER_MICROSECONDS\",\"microseconds\":1800000000}",
        b"\"pool_idle_close\":{\"kind\":\"AFTER_MICROSECONDS\",\"microseconds\":600000000}",
        b"\"echo\":false",
        b"\"tcp_keepalives\":{\"kind\":\"ON\",\"idle_seconds\":30,\"interval_seconds\":10,\"probes\":3}",
        b"\"tcp_user_timeout\":{\"kind\":\"AFTER\",\"microseconds\":30000000}",
        b"\"send\":{\"retain_rerun_input_default\":false}",
        b"\"app_databases\":{\"core\":{\"kind\":\"SAME_AS_ENGINE_DATABASE\"}}",
        b"\"schedules\":[]",
        b"\"profiles\":{}",
        b"\"name\":\"nightly\"",
        b"[]",
        b"{}",
        b"null",
    ],
};

fn check(data: &[u8]) -> Outcome {
    let Ok(text) = std::str::from_utf8(data) else {
        return Outcome::Refused(0);
    };
    let producer = parse_producer_manifest(text).is_ok();
    let worker = parse_worker_manifest(text).is_ok();
    let scheduler = parse_scheduler_manifest(text).is_ok();
    let profiles = parse_worker_profiles(text).is_ok();
    let mut mask = 0u8;
    if producer {
        mask |= 1;
    }
    if worker {
        mask |= 2;
    }
    if scheduler {
        mask |= 4;
    }
    if profiles {
        mask |= 8;
    }
    if mask == 0 {
        Outcome::Refused(0)
    } else {
        Outcome::Accepted(mask)
    }
}
