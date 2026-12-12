//! Every metric name in the dashboard and the alert rules of `deploy/`
//! resolves in the metric catalog (promise O14).

use std::collections::HashSet;
use std::path::PathBuf;

use crate::telemetry::catalog::{MetricId, MetricKind};

/// The Prometheus names that a query may name: the name of each metric, and
/// for a histogram its `_bucket`, `_sum` and `_count` series.
fn resolvable_names() -> HashSet<String> {
    let mut names = HashSet::new();
    for id in MetricId::ALL {
        let spec = id.spec();
        let name = spec.prometheus_name();
        match spec.kind {
            MetricKind::Histogram(_) => {
                for suffix in ["_bucket", "_sum", "_count"] {
                    let _new = names.insert(format!("{name}{suffix}"));
                }
            }
            MetricKind::Counter | MetricKind::Gauge => {
                let _new = names.insert(name);
            }
        }
    }
    names
}

/// The `horsies_*` names in `text`, each once.
fn horsies_names_in(text: &str) -> HashSet<String> {
    let mut names = HashSet::new();
    let bytes = text.as_bytes();
    let mut start = 0;
    while let Some(found) = text[start..].find("horsies_") {
        let begin = start + found;
        let before_ok =
            begin == 0 || !(bytes[begin - 1].is_ascii_alphanumeric() || bytes[begin - 1] == b'_');
        let end = begin
            + text[begin..]
                .find(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
                .unwrap_or(text.len() - begin);
        if before_ok {
            let _new = names.insert(text[begin..end].to_owned());
        }
        start = end.max(begin + 1);
    }
    names
}

fn deploy_file(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("deploy")
        .join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

#[test]
fn every_metric_name_of_the_deploy_files_resolves_in_the_catalog() {
    let known = resolvable_names();
    for file in [
        "prometheus/horsies-alerts.yaml",
        "prometheus/horsies-alerts.test.yaml",
        "grafana/horsies-dashboard.json",
    ] {
        for name in horsies_names_in(&deploy_file(file)) {
            // The alert names (`HorsiesX`) have no underscore; a name with
            // `horsies_` is a metric.
            assert!(
                known.contains(&name),
                "{file} names {name}, not in the catalog"
            );
        }
    }
}

#[test]
fn the_name_scan_reads_names_and_skips_other_words() {
    let names = horsies_names_in("rate(horsies_task_attempts_total[5m]) and my_horsies_x");
    assert_eq!(
        names,
        HashSet::from(["horsies_task_attempts_total".to_owned()])
    );
}
