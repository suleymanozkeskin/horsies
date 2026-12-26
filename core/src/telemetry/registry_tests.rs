//! Tests of the declared label sets, the registry and the exposition.

use std::collections::HashSet;
use std::time::Duration;

use crate::catalog::BuiltInCode;
use crate::feed::refusal_codes;
use crate::telemetry::catalog::{MetricId, MetricKind, Recorder, COMPACT_BUCKET_BOUNDS};
use crate::telemetry::declared::{
    warn_folded_names, CauseCodeValue, DeclaredLookup, DeclaredNames, DeclaredValue,
    ErrorCodeValue, ErrorCodeValues, FoldReason, Folded, FoldedName, FoldedNames, QueueName,
    TaskName, MAX_DECLARED_NAMES, MAX_FOLDED_NAMES_SHOWN,
};
use crate::telemetry::exposition::{escape_help, escape_label_value, gauge_text, render};
use crate::telemetry::labels::{
    group_texts, ClaimPassResult, DeclaredSource, LabelName, LabelValue, LabelValues,
    ERROR_CODE_FIXED,
};
use crate::telemetry::registry::{
    FamilySnapshot, HandleRefused, ProcessFacts, Recorded, Registry, RegistryLabels,
    RegistryRefused, Replaced, SampleValue, WorkerFacts, MAX_LABELS_PER_METRIC,
    MAX_SERIES_PER_METRIC,
};
use crate::test_support::LogCapture;
use crate::{DeclaredErrorCodes, ExecutionMode, UNDECLARED_LABEL};

/// The labels of `horsies.task.retries`.
type RetryLabels = (
    DeclaredValue<TaskName>,
    DeclaredValue<QueueName>,
    CauseCodeValue,
);

/// The labels of `horsies.task.attempts.end_not_known`.
type EndNotKnownLabels = (
    DeclaredValue<TaskName>,
    DeclaredValue<QueueName>,
    ExecutionMode,
);

/// The labels of a worker with the task names `tasks`, the queue `default`,
/// and the codes that `codes` declares.
fn labels_of<S: AsRef<str>>(tasks: &[S], codes: &DeclaredErrorCodes) -> RegistryLabels {
    RegistryLabels {
        tasks: DeclaredNames::new(tasks.iter().map(|task| task.as_ref().to_owned())).declared,
        queues: DeclaredNames::new(["default"]).declared,
        workflows: DeclaredNames::none(),
        schedules: DeclaredNames::none(),
        error_codes: ErrorCodeValues::new([codes]).declared,
        process: ProcessFacts::Worker(WorkerFacts {
            version: "0.8.0".to_owned(),
            profile: "default".to_owned(),
            worker_id: "worker-1".to_owned(),
        }),
    }
}

/// The series of `metric` at a snapshot of `registry`.
fn family(registry: &Registry, metric: MetricId) -> FamilySnapshot {
    registry
        .snapshot()
        .into_iter()
        .find(|family| family.metric == metric)
        .expect("the registry holds the metric")
}

// ---------------------------------------------------------------------------
// Declared label sets
// ---------------------------------------------------------------------------

#[test]
fn a_name_outside_the_declared_names_is_the_fallback() {
    let tasks =
        DeclaredNames::<TaskName>::new(["send_email", "resize_image", "send_email"]).declared;
    assert_eq!(
        tasks.names().to_vec(),
        vec!["send_email".to_owned(), "resize_image".to_owned()]
    );
    assert_eq!(
        tasks.lookup("resize_image"),
        DeclaredLookup::Member(tasks.value_of("resize_image"))
    );
    assert_eq!(tasks.value_of("resize_image").position(), 1);
    assert_eq!(tasks.lookup("ghost"), DeclaredLookup::Outside);
    assert_eq!(tasks.value_of("ghost"), tasks.fallback());
    assert_eq!(tasks.value_of("ghost").position(), 2);
    assert_eq!(
        tasks.texts(),
        vec![
            "send_email".to_owned(),
            "resize_image".to_owned(),
            "(unregistered)".to_owned()
        ]
    );
}

fn folded_name(set: DeclaredSource, name: &str, reason: FoldReason) -> FoldedName {
    FoldedName {
        set,
        name: name.to_owned(),
        reason,
    }
}

/// The empty text and the fallback text of a set are not declared: no
/// refusal, each is named once with its reason, and its value is the
/// fallback. A declared name keeps its own value.
#[test]
fn the_empty_text_and_the_fallback_text_are_folded_into_the_fallback() {
    let Folded {
        declared: queues,
        folded,
    } = DeclaredNames::<QueueName>::new(["default", "", "(unknown)", "", "(unknown)", "default"]);
    assert_eq!(queues.names().to_vec(), vec!["default".to_owned()]);
    assert_eq!(
        folded.names().to_vec(),
        vec![
            folded_name(DeclaredSource::QueueNames, "", FoldReason::EmptyName),
            folded_name(
                DeclaredSource::QueueNames,
                "(unknown)",
                FoldReason::FallbackText
            ),
        ]
    );
    assert_eq!(queues.value_of(""), queues.fallback());
    assert_eq!(queues.value_of("(unknown)"), queues.fallback());
    assert_eq!(
        queues.lookup("default"),
        DeclaredLookup::Member(queues.value_of("default"))
    );
    assert_ne!(queues.value_of("default"), queues.fallback());

    // Each label has its own fallback text: `(unknown)` is a valid task name.
    let Folded {
        declared: tasks,
        folded,
    } = DeclaredNames::<TaskName>::new(["(unregistered)", "(unknown)"]);
    assert_eq!(tasks.names().to_vec(), vec!["(unknown)".to_owned()]);
    assert_eq!(
        folded.names().to_vec(),
        vec![folded_name(
            DeclaredSource::TaskNames,
            "(unregistered)",
            FoldReason::FallbackText
        )]
    );
    assert_eq!(tasks.value_of("(unregistered)"), tasks.fallback());
}

/// A name after [`MAX_DECLARED_NAMES`] names is not declared: no refusal,
/// it is named once, and its value is the fallback. A repeat of a declared
/// name is not folded.
#[test]
fn a_name_past_the_bound_is_folded_into_the_fallback() {
    let at_bound = (0..MAX_DECLARED_NAMES).map(|index| format!("queue_{index}"));
    let Folded { declared, folded } = DeclaredNames::<QueueName>::new(at_bound);
    assert_eq!(declared.names().len(), MAX_DECLARED_NAMES);
    assert_eq!(folded, FoldedNames::none());

    let past_bound = (0..MAX_DECLARED_NAMES)
        .map(|index| format!("queue_{index}"))
        .chain(["late".to_owned(), "queue_0".to_owned(), "late".to_owned()]);
    let Folded {
        declared: queues,
        folded,
    } = DeclaredNames::<QueueName>::new(past_bound);
    assert_eq!(queues.names().len(), MAX_DECLARED_NAMES);
    assert_eq!(
        folded.names().to_vec(),
        vec![folded_name(
            DeclaredSource::QueueNames,
            "late",
            FoldReason::PastBound
        )]
    );
    assert_eq!(queues.value_of("late"), queues.fallback());
    assert_eq!(queues.value_of("queue_0").position(), 0);
}

/// The custom codes after the first [`MAX_DECLARED_NAMES`] (by text) are not
/// declared: no refusal, each is named, and its value is `undeclared`.
#[test]
fn error_codes_past_the_bound_are_undeclared() {
    let codes =
        DeclaredErrorCodes::parse((0..=MAX_DECLARED_NAMES).map(|index| format!("CODE_{index:06}")))
            .expect("valid codes");
    let Folded {
        declared: values,
        folded,
    } = ErrorCodeValues::new([&codes]);
    assert_eq!(values.declared().len(), MAX_DECLARED_NAMES);
    let last = format!("CODE_{MAX_DECLARED_NAMES:06}");
    assert_eq!(
        folded.names().to_vec(),
        vec![folded_name(
            DeclaredSource::CustomErrorCodes,
            &last,
            FoldReason::PastBound
        )]
    );
    let undeclared = values.value_of_code("NOT_A_DECLARED_CODE");
    assert_eq!(values.value_of_code(&last), undeclared);
    assert_ne!(values.value_of_code("CODE_000000"), undeclared);
}

/// The start logs one WARNING line that names each folded name with its
/// set and its reason, and no line when no name is folded.
#[test]
fn one_warning_line_names_each_folded_name_and_no_folded_name_logs_nothing() {
    let capture = LogCapture::new();
    let _default = capture.set_default();
    let folded = DeclaredNames::<TaskName>::new(["(unregistered)", "app.fetch"])
        .folded
        .and(DeclaredNames::<QueueName>::new(["", "default"]).folded);

    warn_folded_names(&"the worker metrics", &folded);
    warn_folded_names(&"the worker metrics", &FoldedNames::none());

    let warnings = capture.lines_starting(tracing::Level::WARN, "");
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert_eq!(
        warnings[0].message,
        "the worker metrics: these names are not declared, and their samples count in the \
         fallback series of their label: \"(unregistered)\" in the task names (the fallback \
         text of the label); \"\" in the queue names (an empty name)"
    );
}

/// The WARNING line names at most [`MAX_FOLDED_NAMES_SHOWN`] names and
/// counts the others.
#[test]
fn the_warning_line_names_at_most_the_shown_bound_and_counts_the_others() {
    let names =
        (0..MAX_DECLARED_NAMES + MAX_FOLDED_NAMES_SHOWN + 3).map(|index| format!("q{index}"));
    let folded = DeclaredNames::<QueueName>::new(names).folded;
    assert_eq!(folded.names().len(), MAX_FOLDED_NAMES_SHOWN + 3);

    let line = folded.to_string();
    assert_eq!(
        line.matches(" in the queue names (past the bound").count(),
        MAX_FOLDED_NAMES_SHOWN
    );
    assert!(
        line.contains(&format!("\"q{MAX_DECLARED_NAMES}\" in the queue names")),
        "{line}"
    );
    assert!(line.ends_with("; and 3 more"), "{line}");
    assert!(!line.contains('\n'));
}

#[test]
fn error_code_values_hold_no_code_the_built_in_the_declared_and_undeclared() {
    let first = DeclaredErrorCodes::parse(["RATE_LIMITED", "CARD_DECLINED"]).expect("a valid set");
    let second = DeclaredErrorCodes::parse(["CARD_DECLINED", "HTTP2_FAILED"]).expect("a valid set");
    let values = ErrorCodeValues::new([&first, &second]).declared;
    assert_eq!(
        values.declared().to_vec(),
        vec![
            "CARD_DECLINED".to_owned(),
            "HTTP2_FAILED".to_owned(),
            "RATE_LIMITED".to_owned()
        ]
    );
    let texts: Vec<String> = group_texts(ERROR_CODE_FIXED)
        .into_iter()
        .map(str::to_owned)
        .chain(values.declared().iter().cloned())
        .chain([UNDECLARED_LABEL.to_owned()])
        .collect();
    let text_of = |value: ErrorCodeValue| texts[value.position() as usize].clone();

    assert_eq!(text_of(ErrorCodeValue::NO_ERROR_CODE), "");
    for code in BuiltInCode::ALL {
        assert_eq!(text_of(values.value_of_code(code.as_str())), code.as_str());
    }
    assert_eq!(
        text_of(values.value_of_code("HTTP2_FAILED")),
        "HTTP2_FAILED"
    );
    // A code that no set given to these values declares.
    assert_eq!(text_of(values.value_of_code("NOT_GIVEN")), UNDECLARED_LABEL);
    assert_eq!(
        ErrorCodeValues::none().value_of_code("ANY_TEXT").position() as usize,
        group_texts(ERROR_CODE_FIXED).len()
    );
}

// ---------------------------------------------------------------------------
// Registry
// ---------------------------------------------------------------------------

#[test]
fn every_metric_of_the_catalog_fits_a_series_key() {
    for metric in MetricId::ALL {
        assert!(
            metric.spec().labels.len() <= MAX_LABELS_PER_METRIC,
            "{}",
            metric.spec().name
        );
    }
}

/// A counter with a label whose values the app declares has no series at
/// the build: its first sample makes the series, and the next one adds.
#[test]
fn a_new_series_is_made_and_an_existing_series_adds() {
    let registry = Registry::new(
        &[MetricId::TaskAttemptsEndNotKnown],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let ended = registry
        .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
        .expect("the handle of the metric");
    let labels = registry.labels();
    let series_labels = (
        labels.tasks.value_of("a"),
        labels.queues.value_of("default"),
        ExecutionMode::Isolated,
    );
    assert!(family(&registry, MetricId::TaskAttemptsEndNotKnown)
        .series
        .is_empty());
    assert_eq!(ended.add(series_labels, 2), Recorded::Added);
    assert_eq!(ended.add(series_labels, 1), Recorded::Added);
    let series = family(&registry, MetricId::TaskAttemptsEndNotKnown).series;
    assert_eq!(series.len(), 1);
    assert_eq!(
        series[0].label_texts,
        vec!["a".to_owned(), "default".to_owned(), "ISOLATED".to_owned()]
    );
    assert_eq!(series[0].value, SampleValue::Counter(3));
}

/// The size of a label set that the core owns: its fixed values, or the one
/// value of the process. `None` for a set of names that the app declares.
fn set_size_of_the_core(values: LabelValues) -> Option<usize> {
    match values {
        LabelValues::Fixed(groups) => Some(group_texts(groups).len()),
        LabelValues::OneProcessValue(_) => Some(1),
        LabelValues::Declared(_) | LabelValues::FixedThenDeclared(_, _) => None,
    }
}

/// Each counter of `recorder` whose every label takes a set that the core
/// owns, with the product of the sizes of its sets: its closed-label
/// series. `horsies.telemetry.series.dropped` is not in the list: the
/// registry counts it itself.
fn closed_label_counters(recorder: Recorder) -> Vec<(MetricId, usize)> {
    MetricId::ALL
        .into_iter()
        .filter(|metric| metric.spec().recorder == recorder)
        .filter(|metric| metric.spec().kind == MetricKind::Counter)
        .filter(|metric| *metric != MetricId::SeriesDropped)
        .filter_map(|metric| {
            metric
                .spec()
                .labels
                .iter()
                .try_fold(1_usize, |product, label| {
                    product.checked_mul(set_size_of_the_core(label.values)?)
                })
                .map(|product| (metric, product))
        })
        .collect()
}

/// A worker registry holds every closed-label series of each counter from
/// its build, at 0: one series per combination of the label values, and
/// one series for a counter with no label.
#[test]
fn a_fresh_worker_registry_holds_every_closed_label_counter_series_at_zero() {
    let registry = Registry::for_worker(labels_of(&["a"], &DeclaredErrorCodes::NONE))
        .expect("the registry builds");

    for (metric, product) in closed_label_counters(Recorder::Worker) {
        let series = family(&registry, metric).series;
        let combinations: HashSet<&Vec<String>> =
            series.iter().map(|one| &one.label_texts).collect();
        assert_eq!(series.len(), product, "{}", metric.spec().name);
        assert_eq!(combinations.len(), product, "{}", metric.spec().name);
        assert!(
            series
                .iter()
                .all(|one| one.value == SampleValue::Counter(0)),
            "{}",
            metric.spec().name
        );
    }
    let text = render(&registry);
    for line in [
        "horsies_worker_beats_failed_total 0\n",
        "horsies_telemetry_events_dropped_total{cause=\"queue_full\"} 0\n",
        "horsies_worker_listener_events_total{event=\"stopped\"} 0\n",
        "horsies_workflow_quarantines_total{reason=\"JOURNAL_MISMATCH\"} 0\n",
        "horsies_recovery_pass_failures_total{step=\"lease_expiry\"} 0\n",
        "horsies_end_path_held_ends_refused_total 0\n",
        "horsies_worker_children_replaced_total{execution=\"SHARED_THREAD\",reason=\"wake_up_stuck\"} 0\n",
    ] {
        assert!(text.contains(line), "{line}{text}");
    }
}

/// A counter with a label whose values the app declares, a gauge and a
/// histogram have no series before their first sample. The info gauge is 1
/// and the series drop counter has one series per metric of the registry.
#[test]
fn every_other_worker_series_waits_for_its_first_sample() {
    let registry = Registry::for_worker(labels_of(&["a"], &DeclaredErrorCodes::NONE))
        .expect("the registry builds");
    let closed: Vec<MetricId> = closed_label_counters(Recorder::Worker)
        .into_iter()
        .map(|(metric, _)| metric)
        .collect();
    let held = registry.snapshot();

    for one in &held {
        let expected = match (one.metric, closed.contains(&one.metric)) {
            (MetricId::WorkerInfo, _) => 1,
            (MetricId::SeriesDropped, _) => held.len() - 1,
            (_, true) => continue,
            (_, false) => 0,
        };
        assert_eq!(one.series.len(), expected, "{}", one.metric.spec().name);
    }
    assert!(!render(&registry).contains("horsies_task_attempts_total{"));
    assert!(!render(&registry).contains("horsies_schedule_fires_refused_total{"));
}

/// The closed-label series of the worker counters are the bound that the
/// documentation of the registry states, and no counter has more than
/// `MAX_SERIES_PER_METRIC` of them, so a zero series never takes the place
/// of a sampled series.
#[test]
fn the_closed_label_counter_series_are_the_stated_bound() {
    let worker = closed_label_counters(Recorder::Worker);
    let fleet = closed_label_counters(Recorder::FleetCollector);

    // The series of the refused held calls follow the code list: 7 calls, and
    // each code that an apply can store plus `(unlisted)`.
    let of_held_calls = 7 * (refusal_codes::all_texts().len() + 1);
    assert_eq!(worker.len(), 28);
    assert_eq!(
        worker.iter().map(|(_, product)| *product).sum::<usize>(),
        254 + of_held_calls
    );
    assert_eq!(
        worker.iter().max_by_key(|(_, product)| *product),
        Some(&(MetricId::HeldCallsRefused, of_held_calls))
    );
    assert_eq!(fleet, vec![(MetricId::FleetQueryErrors, 8)]);
    for (metric, product) in worker.iter().chain(&fleet) {
        assert!(*product <= MAX_SERIES_PER_METRIC, "{}", metric.spec().name);
    }
}

/// A sample of a closed-label series adds to the series that the build
/// made, and makes no new series.
#[test]
fn a_sample_adds_to_its_closed_label_series_of_the_build() {
    let registry = Registry::new(
        &[MetricId::ClaimPasses],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let passes = registry
        .counter::<(ClaimPassResult,)>(MetricId::ClaimPasses)
        .expect("the handle of the metric");

    assert_eq!(passes.add((ClaimPassResult::Claimed,), 2), Recorded::Added);
    assert_eq!(passes.add((ClaimPassResult::Claimed,), 1), Recorded::Added);

    let mut series: Vec<(Vec<String>, SampleValue)> = family(&registry, MetricId::ClaimPasses)
        .series
        .into_iter()
        .map(|one| (one.label_texts, one.value))
        .collect();
    series.sort_by(|left, right| left.0.cmp(&right.0));
    assert_eq!(
        series,
        vec![
            (vec!["claimed".to_owned()], SampleValue::Counter(3)),
            (vec!["empty".to_owned()], SampleValue::Counter(0)),
            (vec!["failed".to_owned()], SampleValue::Counter(0)),
        ]
    );
}

#[test]
fn a_new_series_past_the_series_bound_is_dropped_and_counted() {
    let names: Vec<String> = (0..=MAX_SERIES_PER_METRIC)
        .map(|index| format!("task_{index}"))
        .collect();
    let registry = Registry::new(
        &[MetricId::TaskAttemptsEndNotKnown],
        labels_of(&names, &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let ended = registry
        .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
        .expect("the handle of the metric");
    let labels = registry.labels();
    let default = labels.queues.value_of("default");
    for name in &names[..MAX_SERIES_PER_METRIC] {
        let task = labels.tasks.value_of(name);
        assert_eq!(
            ended.add((task, default, ExecutionMode::Isolated), 1),
            Recorded::Added
        );
    }
    let last = labels.tasks.value_of(&names[MAX_SERIES_PER_METRIC]);
    for _ in 0..2 {
        assert_eq!(
            ended.add((last, default, ExecutionMode::Isolated), 1),
            Recorded::DroppedAtSeriesBound
        );
    }
    assert_eq!(
        registry.series_dropped(MetricId::TaskAttemptsEndNotKnown),
        2
    );
    let first = labels.tasks.value_of(&names[0]);
    assert_eq!(
        ended.add((first, default, ExecutionMode::Isolated), 1),
        Recorded::Added
    );
    assert_eq!(
        family(&registry, MetricId::TaskAttemptsEndNotKnown)
            .series
            .len(),
        MAX_SERIES_PER_METRIC
    );
    assert!(render(&registry).contains(
        "horsies_telemetry_series_dropped_total{metric=\"horsies.task.attempts.end_not_known\"} 2\n"
    ));
}

#[test]
fn a_value_of_another_registry_s_names_is_outside_the_label_set() {
    let other = DeclaredNames::<TaskName>::new(["a", "b", "c"]).declared;
    let registry = Registry::new(
        &[MetricId::TaskAttemptsEndNotKnown],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let ended = registry
        .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
        .expect("the handle of the metric");
    let default = registry.labels().queues.value_of("default");
    // "c" is at position 2; the task label of the registry has "a" and the
    // fallback.
    assert_eq!(
        ended.add((other.value_of("c"), default, ExecutionMode::Isolated), 1),
        Recorded::OutsideLabelSet {
            label: LabelName::Task
        }
    );
    assert!(family(&registry, MetricId::TaskAttemptsEndNotKnown)
        .series
        .is_empty());
    assert_eq!(
        registry.series_dropped(MetricId::TaskAttemptsEndNotKnown),
        0
    );
}

#[test]
fn a_duration_counts_in_the_first_bucket_whose_bound_holds_it() {
    let registry = Registry::new(
        &[MetricId::TaskRecordDuration],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let record = registry
        .histogram::<(ExecutionMode,)>(MetricId::TaskRecordDuration)
        .expect("the handle of the metric");
    let last_bound = Duration::from_secs(60);
    for duration in [
        Duration::from_millis(5),
        Duration::from_millis(5) + Duration::from_nanos(1),
        last_bound,
        last_bound + Duration::from_nanos(1),
    ] {
        assert_eq!(
            record.observe((ExecutionMode::Isolated,), duration),
            Recorded::Added
        );
    }
    let mut buckets = vec![0_u64; COMPACT_BUCKET_BOUNDS.len() + 1];
    // The bounds are 1 ms, 5 ms, 10 ms, ... 60 s: 5 ms holds in the second
    // bucket, a nanosecond more in the third, 60 s in the last bound, and a
    // nanosecond more only in the `+Inf` bucket.
    buckets[1] = 1;
    buckets[2] = 1;
    buckets[10] = 1;
    buckets[11] = 1;
    assert_eq!(
        family(&registry, MetricId::TaskRecordDuration).series[0].value,
        SampleValue::Histogram {
            buckets,
            sum_micros: 5_000 + 5_000 + 60_000_000 + 60_000_000,
        }
    );
}

#[test]
fn a_gauge_holds_the_last_value_set() {
    let registry = Registry::new(
        &[MetricId::Seats],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let seats = registry
        .gauge::<(ExecutionMode,)>(MetricId::Seats)
        .expect("the handle of the metric");
    assert_eq!(
        seats.set((ExecutionMode::SharedAsync,), 16.0),
        Recorded::Added
    );
    assert_eq!(
        seats.set((ExecutionMode::SharedAsync,), 8.0),
        Recorded::Added
    );
    assert_eq!(
        family(&registry, MetricId::Seats).series[0].value,
        SampleValue::Gauge(8.0)
    );
}

#[test]
fn a_handle_needs_the_metric_its_kind_and_its_label_sets() {
    let registry = Registry::new(
        &[MetricId::Seats, MetricId::ClaimPasses],
        labels_of(&["a"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    assert!(matches!(
        registry.counter::<(ClaimPassResult,)>(MetricId::TaskRetries),
        Err(HandleRefused::NotInRegistry {
            metric: MetricId::TaskRetries
        })
    ));
    assert!(matches!(
        registry.counter::<(ExecutionMode,)>(MetricId::Seats),
        Err(HandleRefused::KindDiffers {
            metric: MetricId::Seats
        })
    ));
    assert!(matches!(
        registry.counter::<(ExecutionMode,)>(MetricId::ClaimPasses),
        Err(HandleRefused::LabelsDiffer {
            metric: MetricId::ClaimPasses
        })
    ));
    assert!(matches!(
        registry.counter::<(MetricId,)>(MetricId::SeriesDropped),
        Err(HandleRefused::CountedByTheRegistry {
            metric: MetricId::SeriesDropped
        })
    ));
    assert!(registry
        .counter::<(ClaimPassResult,)>(MetricId::ClaimPasses)
        .is_ok());
}

#[test]
fn the_worker_registry_holds_the_worker_metrics_and_its_info_series_is_one() {
    let registry = Registry::for_worker(labels_of(&["a"], &DeclaredErrorCodes::NONE))
        .expect("the registry builds");
    let held: Vec<MetricId> = registry
        .snapshot()
        .iter()
        .map(|family| family.metric)
        .collect();
    let worker: Vec<MetricId> = MetricId::ALL
        .into_iter()
        .filter(|metric| metric.spec().recorder == Recorder::Worker)
        .collect();
    assert_eq!(held, worker);
    assert!(render(&registry)
        .contains("horsies_worker_info{version=\"0.8.0\",profile=\"default\"} 1\n"));
}

#[test]
fn a_registry_of_another_process_refuses_a_worker_fact_label() {
    let mut labels = labels_of(&["a"], &DeclaredErrorCodes::NONE);
    labels.process = ProcessFacts::NotAWorker;
    assert_eq!(
        Registry::new(&[MetricId::WorkerInfo], labels.clone()).err(),
        Some(RegistryRefused::NoWorkerFacts {
            metric: MetricId::WorkerInfo
        })
    );
    let registry =
        Registry::new(&[MetricId::FleetWorkersTelemetryDown], labels).expect("the registry builds");
    let down = registry
        .gauge::<()>(MetricId::FleetWorkersTelemetryDown)
        .expect("the handle of the metric");
    assert_eq!(down.set((), 2.0), Recorded::Added);
    assert!(render(&registry).contains("\nhorsies_fleet_workers_telemetry_down 2\n"));
}

#[test]
fn concurrent_samples_are_counted_exactly() {
    const THREADS: usize = 8;
    const SAMPLES_PER_THREAD: u64 = 10_000;
    let names: Vec<String> = (0..THREADS).map(|index| format!("task_{index}")).collect();
    let registry = Registry::new(
        &[
            MetricId::TaskAttemptsEndNotKnown,
            MetricId::TaskSlotWaitDuration,
        ],
        labels_of(&names, &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let ended = registry
        .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
        .expect("the handle of the metric");
    let slot_wait = registry
        .histogram::<(ExecutionMode,)>(MetricId::TaskSlotWaitDuration)
        .expect("the handle of the metric");
    let labels = registry.labels();
    let default = labels.queues.value_of("default");
    let shared = labels.tasks.value_of(&names[0]);
    std::thread::scope(|scope| {
        for name in &names {
            let own = labels.tasks.value_of(name);
            let ended = ended.clone();
            let slot_wait = slot_wait.clone();
            let _thread = scope.spawn(move || {
                for _ in 0..SAMPLES_PER_THREAD {
                    assert_eq!(
                        ended.add((own, default, ExecutionMode::Isolated), 1),
                        Recorded::Added
                    );
                    assert_eq!(
                        ended.add((shared, default, ExecutionMode::SharedThread), 1),
                        Recorded::Added
                    );
                    assert_eq!(
                        slot_wait.observe((ExecutionMode::Isolated,), Duration::from_millis(1)),
                        Recorded::Added
                    );
                }
            });
        }
    });
    let all_samples = THREADS as u64 * SAMPLES_PER_THREAD;
    let series = family(&registry, MetricId::TaskAttemptsEndNotKnown).series;
    assert_eq!(series.len(), THREADS + 1);
    for one in &series {
        let expected = match one.label_texts[2].as_str() {
            "SHARED_THREAD" => all_samples,
            _ => SAMPLES_PER_THREAD,
        };
        assert_eq!(
            one.value,
            SampleValue::Counter(expected),
            "{:?}",
            one.label_texts
        );
    }
    let mut buckets = vec![0_u64; COMPACT_BUCKET_BOUNDS.len() + 1];
    buckets[0] = all_samples;
    assert_eq!(
        family(&registry, MetricId::TaskSlotWaitDuration).series[0].value,
        SampleValue::Histogram {
            buckets,
            sum_micros: all_samples * 1_000,
        }
    );
}

// ---------------------------------------------------------------------------
// Exposition
// ---------------------------------------------------------------------------

/// The exposition of [`golden_registry`].
const GOLDEN: &str = r#"# HELP horsies_task_retries_total Attempts whose outcome write scheduled a retry, by the error code that ended the attempt. A retry always has a code.
# TYPE horsies_task_retries_total counter
horsies_task_retries_total{task="(unregistered)",queue="default",error_code="undeclared"} 1
horsies_task_retries_total{task="resize_image",queue="default",error_code="TASK_TIMEOUT"} 1
horsies_task_retries_total{task="send_email",queue="default",error_code="CARD_DECLINED"} 2
# HELP horsies_task_slot_wait_duration_seconds Time from the claim result in the worker to the placement of the attempt on a child.
# TYPE horsies_task_slot_wait_duration_seconds histogram
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.001"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.005"} 1
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.01"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.025"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.05"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.1"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.25"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="0.5"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="1"} 2
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="5"} 3
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="60"} 3
horsies_task_slot_wait_duration_seconds_bucket{execution="ISOLATED",le="+Inf"} 3
horsies_task_slot_wait_duration_seconds_sum{execution="ISOLATED"} 2.01
horsies_task_slot_wait_duration_seconds_count{execution="ISOLATED"} 3
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.001"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.005"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.01"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.025"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.05"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.1"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.25"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="0.5"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="1"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="5"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="60"} 0
horsies_task_slot_wait_duration_seconds_bucket{execution="SHARED_ASYNC",le="+Inf"} 1
horsies_task_slot_wait_duration_seconds_sum{execution="SHARED_ASYNC"} 172800
horsies_task_slot_wait_duration_seconds_count{execution="SHARED_ASYNC"} 1
# HELP horsies_telemetry_series_dropped_total Samples that were dropped because their metric holds its greatest number of series, by metric.
# TYPE horsies_telemetry_series_dropped_total counter
horsies_telemetry_series_dropped_total{metric="horsies.task.retries"} 0
horsies_telemetry_series_dropped_total{metric="horsies.task.slot_wait.duration"} 0
horsies_telemetry_series_dropped_total{metric="horsies.worker.info"} 0
horsies_telemetry_series_dropped_total{metric="horsies.worker.seats"} 0
# HELP horsies_worker_info Always 1. version is the horsies version of the process; profile is the name of the Worker that the process runs.
# TYPE horsies_worker_info gauge
horsies_worker_info{version="0.8.0",profile="default"} 1
# HELP horsies_worker_seats Seats that the worker runs, by execution class.
# TYPE horsies_worker_seats gauge
horsies_worker_seats{execution="ISOLATED"} 4
horsies_worker_seats{execution="SHARED_ASYNC"} 16
"#;

/// The cause label of the code `code`, which is no empty code.
fn cause(code: ErrorCodeValue) -> CauseCodeValue {
    code.as_cause()
        .expect("a code of a retry is not the empty code")
}

/// A worker registry of four metrics with samples in each.
fn golden_registry() -> Registry {
    let declared = DeclaredErrorCodes::parse(["CARD_DECLINED"]).expect("a valid set");
    let registry = Registry::new(
        &[
            MetricId::TaskRetries,
            MetricId::TaskSlotWaitDuration,
            MetricId::Seats,
            MetricId::WorkerInfo,
        ],
        labels_of(&["send_email", "resize_image"], &declared),
    )
    .expect("the registry builds");
    let retries = registry
        .counter::<RetryLabels>(MetricId::TaskRetries)
        .expect("the handle of the metric");
    let slot_wait = registry
        .histogram::<(ExecutionMode,)>(MetricId::TaskSlotWaitDuration)
        .expect("the handle of the metric");
    let seats = registry
        .gauge::<(ExecutionMode,)>(MetricId::Seats)
        .expect("the handle of the metric");
    let labels = registry.labels();
    let default = labels.queues.value_of("default");
    let card = labels.error_codes.value_of_code("CARD_DECLINED");
    let timeout = labels
        .error_codes
        .value_of_code(BuiltInCode::TaskTimeout.as_str());
    let undeclared = labels.error_codes.value_of_code("NOT_DECLARED");
    let samples = [
        retries.add(
            (labels.tasks.value_of("send_email"), default, cause(card)),
            2,
        ),
        retries.add(
            (
                labels.tasks.value_of("resize_image"),
                default,
                cause(timeout),
            ),
            1,
        ),
        retries.add(
            (labels.tasks.value_of("ghost"), default, cause(undeclared)),
            1,
        ),
        slot_wait.observe((ExecutionMode::Isolated,), Duration::from_millis(3)),
        slot_wait.observe((ExecutionMode::Isolated,), Duration::from_millis(7)),
        slot_wait.observe((ExecutionMode::Isolated,), Duration::from_secs(2)),
        slot_wait.observe(
            (ExecutionMode::SharedAsync,),
            Duration::from_secs(2 * 86_400),
        ),
        seats.set((ExecutionMode::Isolated,), 4.0),
        seats.set((ExecutionMode::SharedAsync,), 16.0),
    ];
    assert!(
        samples.iter().all(|recorded| *recorded == Recorded::Added),
        "{samples:?}"
    );
    registry
}

#[test]
fn the_exposition_is_the_golden_text() {
    let text = render(&golden_registry());
    assert!(
        text == GOLDEN,
        "the exposition differs from the golden text; it is:\n{text}"
    );
}

#[test]
fn the_same_values_give_the_same_text_in_any_order() {
    let names = ["b", "a", "c"];
    let render_after = |order: &[&str]| -> String {
        let registry = Registry::new(
            &[MetricId::TaskAttemptsEndNotKnown],
            labels_of(&names, &DeclaredErrorCodes::NONE),
        )
        .expect("the registry builds");
        let ended = registry
            .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
            .expect("the handle of the metric");
        let labels = registry.labels();
        let default = labels.queues.value_of("default");
        for name in order {
            assert_eq!(
                ended.add(
                    (
                        labels.tasks.value_of(name),
                        default,
                        ExecutionMode::Isolated
                    ),
                    1
                ),
                Recorded::Added
            );
        }
        let first = render(&registry);
        assert_eq!(render(&registry), first);
        first
    };
    let forward = render_after(&["a", "b", "c"]);
    assert_eq!(render_after(&["c", "a", "b"]), forward);
    let a = forward.find("task=\"a\"").expect("the series of a");
    let b = forward.find("task=\"b\"").expect("the series of b");
    let c = forward.find("task=\"c\"").expect("the series of c");
    assert!(a < b && b < c, "{forward}");
}

#[test]
fn label_values_and_help_texts_are_escaped() {
    assert_eq!(escape_label_value("a\\b\"c\nd"), "a\\\\b\\\"c\\nd");
    assert_eq!(escape_help("a\\b\"c\nd"), "a\\\\b\"c\\nd");
    let registry = Registry::new(
        &[MetricId::TaskAttemptsEndNotKnown],
        labels_of(&["say \"hi\"\\\n"], &DeclaredErrorCodes::NONE),
    )
    .expect("the registry builds");
    let ended = registry
        .counter::<EndNotKnownLabels>(MetricId::TaskAttemptsEndNotKnown)
        .expect("the handle of the metric");
    let labels = registry.labels();
    let task = labels.tasks.value_of("say \"hi\"\\\n");
    let default = labels.queues.value_of("default");
    assert_eq!(
        ended.add((task, default, ExecutionMode::Isolated), 1),
        Recorded::Added
    );
    assert!(render(&registry).contains(
        r#"horsies_task_attempts_end_not_known_total{task="say \"hi\"\\\n",queue="default",execution="ISOLATED"} 1"#
    ));
}

#[test]
fn gauge_values_print_in_the_prometheus_form() {
    assert_eq!(gauge_text(f64::NAN), "NaN");
    assert_eq!(gauge_text(f64::INFINITY), "+Inf");
    assert_eq!(gauge_text(f64::NEG_INFINITY), "-Inf");
    assert_eq!(gauge_text(4.0), "4");
    assert_eq!(gauge_text(0.25), "0.25");
    assert_eq!(gauge_text(1e21), "1000000000000000000000");
}

// ---------------------------------------------------------------------------
// Gauge replacement
// ---------------------------------------------------------------------------

/// The labels of a process that is not a worker, with the queues `queues`.
fn collector_labels(queues: &[String]) -> RegistryLabels {
    let mut labels = labels_of(&["a"], &DeclaredErrorCodes::NONE);
    labels.process = ProcessFacts::NotAWorker;
    labels.queues = DeclaredNames::new(queues.iter().cloned()).declared;
    labels
}

#[test]
fn a_gauge_replacement_holds_only_the_new_series_and_no_series_clears_it() {
    let registry =
        Registry::new(&[MetricId::FleetSeats], collector_labels(&[])).expect("the registry builds");
    let seats = registry
        .gauge::<(ExecutionMode,)>(MetricId::FleetSeats)
        .expect("the handle of the metric");
    assert_eq!(seats.set((ExecutionMode::Isolated,), 4.0), Recorded::Added);
    let replaced = seats.replace_all([
        ((ExecutionMode::SharedAsync,), 2.0),
        ((ExecutionMode::SharedThread,), 1.0),
        ((ExecutionMode::SharedThread,), 3.0),
    ]);
    assert_eq!(
        replaced,
        Replaced {
            held: 2,
            dropped_at_series_bound: 0,
            outside_label_set: 0,
        }
    );
    let text = render(&registry);
    assert!(!text.contains("horsies_fleet_seats{execution=\"ISOLATED\"}"));
    assert!(text.contains("horsies_fleet_seats{execution=\"SHARED_ASYNC\"} 2\n"));
    assert!(text.contains("horsies_fleet_seats{execution=\"SHARED_THREAD\"} 3\n"));

    let cleared = seats.replace_all(Vec::new());
    assert_eq!(cleared.held, 0);
    assert!(!render(&registry).contains("horsies_fleet_seats{"));
}

#[test]
fn a_gauge_replacement_past_the_series_bound_drops_and_counts_the_rest() {
    let names: Vec<String> = (0..=MAX_SERIES_PER_METRIC)
        .map(|index| format!("queue_{index}"))
        .collect();
    let registry = Registry::new(&[MetricId::FleetUnservedClasses], collector_labels(&names))
        .expect("the registry builds");
    let unserved = registry
        .gauge::<(DeclaredValue<QueueName>, ExecutionMode)>(MetricId::FleetUnservedClasses)
        .expect("the handle of the metric");
    let queues = &registry.labels().queues;
    let replaced = unserved.replace_all(
        names
            .iter()
            .map(|name| ((queues.value_of(name), ExecutionMode::Isolated), 1.0)),
    );
    assert_eq!(
        replaced,
        Replaced {
            held: MAX_SERIES_PER_METRIC,
            dropped_at_series_bound: 1,
            outside_label_set: 0,
        }
    );
    assert_eq!(registry.series_dropped(MetricId::FleetUnservedClasses), 1);
}

#[test]
fn a_gauge_replacement_drops_a_value_of_the_declared_names_of_another_registry() {
    let one = vec!["a".to_owned()];
    let three = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let registry = Registry::new(&[MetricId::FleetUnservedClasses], collector_labels(&one))
        .expect("the registry builds");
    let other = DeclaredNames::<QueueName>::new(three).declared;
    let unserved = registry
        .gauge::<(DeclaredValue<QueueName>, ExecutionMode)>(MetricId::FleetUnservedClasses)
        .expect("the handle of the metric");
    let replaced = unserved.replace_all([
        ((other.value_of("a"), ExecutionMode::Isolated), 1.0),
        ((other.value_of("c"), ExecutionMode::Isolated), 1.0),
    ]);
    assert_eq!(
        replaced,
        Replaced {
            held: 1,
            dropped_at_series_bound: 0,
            outside_label_set: 1,
        }
    );
}
