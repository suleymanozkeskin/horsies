use super::*;
use crate::broker::registries::{
    ClusterSettingsDeclaration, ExecutionMode, RetentionClassDeclaration, RetentionFamily,
    RetentionKind, TaskDeclaration, TaskOptionsSpec, TaskPlacement,
};

fn task(name: &str, queue: Option<&str>, published: &[&str]) -> TaskDeclaration {
    let placement = match queue {
        Some(queue_name) => TaskPlacement::Queued {
            queue_name: queue_name.to_owned(),
            execution_mode: ExecutionMode::Isolated,
            run_limit: None,
            retention: Some(RetentionKind::Period { days: 14 }),
        },
        None => TaskPlacement::DatabaseStep,
    };
    TaskDeclaration {
        name: name.to_owned(),
        placement,
        options: TaskOptionsSpec::from_encoded(b"{}".to_vec()),
        published_value_names: published.iter().map(|name| (*name).to_owned()).collect(),
    }
}

fn definitions_with(tasks: Vec<TaskDeclaration>) -> AppDefinitions {
    AppDefinitions {
        queues: Vec::new(),
        retention_classes: vec![RetentionClassDeclaration {
            family: RetentionFamily::Task,
            kind: RetentionKind::Period { days: 14 },
        }],
        error_codes: Vec::new(),
        run_limits: Vec::new(),
        tasks,
        workflows: Vec::new(),
        workflow_versions: Vec::new(),
        code_schedules: Vec::new(),
        cluster_settings: ClusterSettingsDeclaration {
            stored_value_limit: 8_388_608,
            cluster_cap: None,
            worker_snapshot_days: 7,
            incident_record_days: 30,
            request_record_days: 1,
            batches_at_once: 4,
            lock_entries_for_other_apps: crate::core::defaults::DEFAULT_LOCK_ENTRIES_FOR_OTHER_APPS,
        },
    }
}

#[test]
fn the_name_capacity_counts_the_retention_classes_and_each_task_with_its_queue_and_its_published_values(
) {
    let definitions = definitions_with(vec![
        task("a", Some("fast"), &["x", "y"]),
        task("b", None, &[]),
    ]);

    // 1 class + (1 + 1 + 2) for task a + 1 for task b
    assert_eq!(name_capacity_of(&definitions), 6);
}

#[test]
fn the_name_capacity_of_empty_definitions_is_the_retention_classes_alone() {
    assert_eq!(name_capacity_of(&definitions_with(Vec::new())), 1);
}

#[test]
fn a_plain_app_codec_gives_the_no_value_codec_and_a_codec_gives_itself() {
    let plain = value_codec_of(&AppCodec::PlainValues);
    let own: Arc<dyn ValueCodec> = Arc::new(NoValueCodec);
    let given = value_codec_of(&AppCodec::Codec(Arc::clone(&own)));

    assert!(Arc::ptr_eq(&given, &own));
    assert!(!Arc::ptr_eq(&plain, &own));
}

#[test]
fn a_stage_cell_starts_not_connected_and_close_takes_the_stage_once() {
    let cell = StageCell::new();
    assert!(!cell.is_closed());

    assert!(matches!(cell.take_for_close(), ClientStage::NotConnected));
    assert!(cell.is_closed());
    assert!(matches!(cell.take_for_close(), ClientStage::Closed));
}

#[test]
fn a_wait_of_zero_keeps_the_connect_bound_and_a_longer_wait_shortens_it() {
    assert_eq!(
        ConnectWait::of_wait(Duration::ZERO),
        ConnectWait::ForConnectBound
    );
    let length = Duration::from_millis(250);
    assert_eq!(ConnectWait::of_wait(length), ConnectWait::UpTo(length));
}
