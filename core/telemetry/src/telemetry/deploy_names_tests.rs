//! Every metric name and every label in the dashboard and the alert rules of
//! `deploy/` resolves in the metric catalog (promise O14).
//!
//! - A name resolves when it is the Prometheus name of a metric (for a
//!   histogram also its `_bucket`, `_sum` and `_count` series).
//! - A label in a selector (`name{label="value"}`) must be a label of that
//!   metric (`le` for a `_bucket` series), or a scrape label (`job`,
//!   `instance`).
//! - A label in a `by (...)` or `without (...)` clause must be a label of
//!   one of the metrics of the same expression, or a scrape label.
//! - The label values are checked by the tests of the clients.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crate::telemetry::catalog::{MetricId, MetricKind};

/// The labels that a scrape adds to every series.
const SCRAPE_LABELS: [&str; 2] = ["job", "instance"];

/// The files of `deploy/` that hold queries.
const QUERY_FILES: [&str; 3] = [
    "prometheus/perennial-alerts.yaml",
    "prometheus/perennial-alerts.test.yaml",
    "grafana/perennial-dashboard.json",
];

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

/// The label names of each name that a query may name.
fn labels_by_name() -> HashMap<String, HashSet<String>> {
    let mut map = HashMap::new();
    for id in MetricId::ALL {
        let spec = id.spec();
        let name = spec.prometheus_name();
        let labels: HashSet<String> = spec
            .labels
            .iter()
            .map(|label| label.name.prometheus_name().to_owned())
            .collect();
        match spec.kind {
            MetricKind::Histogram(_) => {
                let mut with_le = labels.clone();
                let _new = with_le.insert("le".to_owned());
                let _old = map.insert(format!("{name}_bucket"), with_le);
                let _old = map.insert(format!("{name}_sum"), labels.clone());
                let _old = map.insert(format!("{name}_count"), labels);
            }
            MetricKind::Counter | MetricKind::Gauge => {
                let _old = map.insert(name, labels);
            }
        }
    }
    map
}

/// The label names of the selector that starts at `open`, the byte of `{`.
/// A name is read outside the double quotes, before `=`, `!=`, `=~` or `!~`.
fn selector_labels(text: &str, open: usize) -> Vec<String> {
    let bytes = text.as_bytes();
    let mut labels = Vec::new();
    let mut inside_quotes = false;
    let mut at = open + 1;
    while at < bytes.len() {
        let byte = bytes[at];
        match (inside_quotes, byte) {
            (_, b'"') => inside_quotes = !inside_quotes,
            (false, b'}') => break,
            (false, byte) if byte.is_ascii_alphabetic() || byte == b'_' => {
                let begin = at;
                while at + 1 < bytes.len()
                    && (bytes[at + 1].is_ascii_alphanumeric() || bytes[at + 1] == b'_')
                {
                    at += 1;
                }
                let name = &text[begin..=at];
                let rest = text[at + 1..].trim_start();
                if rest.starts_with('=') || rest.starts_with("!=") || rest.starts_with("!~") {
                    labels.push(name.to_owned());
                }
            }
            _ => {}
        }
        at += 1;
    }
    labels
}

/// The `perennial_*` names of `text` with the labels of the selector that
/// follows each one: `(name, labels)`.
fn selectors_in(text: &str) -> Vec<(String, Vec<String>)> {
    let mut found = Vec::new();
    for name in perennial_names_in(text) {
        let mut start = 0;
        while let Some(at) = text[start..].find(&name) {
            let begin = start + at;
            let end = begin + name.len();
            let before_ok = begin == 0
                || !(text.as_bytes()[begin - 1].is_ascii_alphanumeric()
                    || text.as_bytes()[begin - 1] == b'_');
            let after = text.as_bytes().get(end).copied();
            let exact =
                !matches!(after, Some(byte) if byte.is_ascii_alphanumeric() || byte == b'_');
            if before_ok && exact {
                let labels = match after {
                    Some(b'{') => selector_labels(text, end),
                    _ => Vec::new(),
                };
                found.push((name.clone(), labels));
            }
            start = end;
        }
    }
    found
}

/// The grouping clauses of `text`: `(byte offset, label names)` of each
/// `by (...)` and `without (...)`.
fn grouping_clauses(text: &str) -> Vec<(usize, Vec<String>)> {
    let mut clauses = Vec::new();
    for keyword in ["by (", "without ("] {
        let mut start = 0;
        while let Some(at) = text[start..].find(keyword) {
            let begin = start + at;
            let list_start = begin + keyword.len();
            let before_ok = begin == 0
                || !(text.as_bytes()[begin - 1].is_ascii_alphanumeric()
                    || text.as_bytes()[begin - 1] == b'_');
            if let (true, Some(close)) = (before_ok, text[list_start..].find(')')) {
                let labels = text[list_start..list_start + close]
                    .split(',')
                    .map(|label| label.trim().to_owned())
                    .filter(|label| !label.is_empty())
                    .collect();
                clauses.push((begin, labels));
            }
            start = list_start;
        }
    }
    clauses
}

/// The expression around the byte `at`: from the last `expr` key before it
/// to the end of the value (the next key of the rule, or the end of the
/// JSON string).
fn expression_around(text: &str, at: usize) -> &str {
    let begin = text[..at].rfind("expr").unwrap_or(0);
    let tail = &text[at..];
    let stops = [
        "\n        for:",
        "\n        labels:",
        "\n        annotations:",
        "\",\n",
    ];
    let end = stops
        .iter()
        .filter_map(|stop| tail.find(stop))
        .min()
        .map_or(text.len(), |stop| at + stop);
    &text[begin..end]
}

/// The `perennial_*` names in `text`, each once.
fn perennial_names_in(text: &str) -> HashSet<String> {
    let mut names = HashSet::new();
    let bytes = text.as_bytes();
    let mut start = 0;
    while let Some(found) = text[start..].find("perennial_") {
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
        .join("../..")
        .join("deploy")
        .join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

#[test]
fn every_metric_name_of_the_deploy_files_resolves_in_the_catalog() {
    let known = resolvable_names();
    for file in QUERY_FILES {
        for name in perennial_names_in(&deploy_file(file)) {
            // The alert names (`PerennialX`) have no underscore; a name with
            // `perennial_` is a metric.
            assert!(
                known.contains(&name),
                "{file} names {name}, not in the catalog"
            );
        }
    }
}

#[test]
fn the_name_scan_reads_names_and_skips_other_words() {
    let names = perennial_names_in("rate(perennial_task_attempts_total[5m]) and my_perennial_x");
    assert_eq!(
        names,
        HashSet::from(["perennial_task_attempts_total".to_owned()])
    );
}

#[test]
fn every_label_of_a_selector_in_the_deploy_files_is_a_label_of_its_metric() {
    let labels = labels_by_name();
    for file in QUERY_FILES {
        for (name, selector) in selectors_in(&deploy_file(file)) {
            let Some(held) = labels.get(&name) else {
                panic!("{file} names {name}, not in the catalog");
            };
            for label in selector {
                assert!(
                    held.contains(&label) || SCRAPE_LABELS.contains(&label.as_str()),
                    "{file}: {name} has no label {label}; its labels are {held:?}"
                );
            }
        }
    }
}

#[test]
fn every_label_of_a_grouping_clause_in_the_deploy_files_is_a_label_of_a_metric_of_its_expression() {
    let labels = labels_by_name();
    for file in QUERY_FILES {
        let text = deploy_file(file);
        for (at, clause) in grouping_clauses(&text) {
            let expression = expression_around(&text, at);
            let names: HashSet<String> = perennial_names_in(expression);
            assert!(
                !names.is_empty(),
                "{file}: the grouping clause at byte {at} has no metric in its expression"
            );
            for label in clause {
                let held = names.iter().any(|name| {
                    labels
                        .get(name)
                        .is_some_and(|metric_labels| metric_labels.contains(&label))
                });
                assert!(
                    held || SCRAPE_LABELS.contains(&label.as_str()),
                    "{file}: the label {label} of a grouping clause is a label of none of {names:?}"
                );
            }
        }
    }
}

#[test]
fn the_selector_scan_reads_the_labels_outside_the_quotes() {
    let text = r#"sum(rate(perennial_task_attempts_total{task=~"a|b", outcome!="X"}[5m])) and perennial_worker_seats"#;
    let found = selectors_in(text);
    let attempts: Vec<&(String, Vec<String>)> = found
        .iter()
        .filter(|(name, _)| name == "perennial_task_attempts_total")
        .collect();
    assert_eq!(attempts[0].1, vec!["task".to_owned(), "outcome".to_owned()]);
    let seats: Vec<&(String, Vec<String>)> = found
        .iter()
        .filter(|(name, _)| name == "perennial_worker_seats")
        .collect();
    assert!(seats[0].1.is_empty());
}

#[test]
fn a_label_that_the_catalog_removed_is_found_by_the_scan() {
    let labels = labels_by_name();
    let held = &labels["perennial_task_attempts_total"];
    assert!(!held.contains("queue"));
    assert!(!held.contains("worker_id"));
    assert!(!labels["perennial_worker_info"].contains("worker_id"));
}
