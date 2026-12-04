//! Tests of the start command and its fingerprint (pure), and the start
//! of a resend whose declaration differs (database).

use std::collections::HashMap;

use uuid::Uuid;

use super::*;
use crate::broker::workflow_start::{ClientStartOutcome, ExistingRun, IdHolder};
use crate::broker::PostgresBroker;
use crate::core::workflow::node::{
    ActionDeclaration, FailedDependencyTolerance, JoinType, NodeAction, SubWorkflowParameters,
};
use crate::core::{AnyNode, OnError, WorkflowSpec};
use crate::telemetry::trace_carrier::SendTrace;
use crate::test_support::child_specs::TestChildSpecs;
use crate::test_support::sql::TestPool;

/// The lowercase hex text of `bytes`.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A command of two task nodes, with a value in each element of the
/// canonical array.
fn command() -> StartCommandV1<'static> {
    StartCommandV1 {
        name: "nightly_report",
        definition_key: Some("tests.start_once.nightly.v1"),
        on_error: "fail",
        output_task_index: Some(1),
        success_policy: None,
        nodes: vec![
            StartNodeV1 {
                task_index: 0,
                node_id: Some("fetch"),
                task_name: "fetch",
                input: r#"{"day":"2026-11-23"}"#,
                queue_name: "default",
                priority: 100,
                dependencies: "[]",
                args_from: None,
                workflow_context_from: None,
                allow_failed_dependencies: false,
                join_type: "all",
                min_success: None,
                task_options: Some(r#"{"retry":"none"}"#),
                retention_class_key: Some("forever"),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: None,
            },
            StartNodeV1 {
                task_index: 1,
                node_id: Some("report"),
                task_name: "report",
                input: "{}",
                queue_name: "default",
                priority: 50,
                dependencies: "[0]",
                args_from: Some(r#"{"rows":0}"#),
                workflow_context_from: Some(r#"["fetch"]"#),
                allow_failed_dependencies: false,
                join_type: "all",
                min_success: None,
                task_options: None,
                retention_class_key: Some("standard_30d"),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: None,
            },
        ],
    }
}

/// The canonical form and the digest of a fixed command. A release that
/// changes either turns every repeat start of a run that an earlier release
/// started into a conflict, so a change of the form is a new version.
#[test]
fn a_fixed_command_has_its_released_canonical_form_and_digest() {
    let command = command();

    assert_eq!(
        String::from_utf8(command.canonical_bytes()).expect("UTF-8"),
        concat!(
            r#"[1,"nightly_report","tests.start_once.nightly.v1","fail",1,null,"#,
            r#"[[0,"fetch","fetch","{\"day\":\"2026-11-23\"}","default",100,"[]",null,null,false,"#,
            r#""all",null,"{\"retry\":\"none\"}","forever",false,null,null],"#,
            r#"[1,"report","report","{}","default",50,"[0]","{\"rows\":0}","[\"fetch\"]",false,"#,
            r#""all",null,null,"standard_30d",false,null,null]]]"#,
        )
    );
    let fingerprint = command.fingerprint();
    assert_eq!(fingerprint.version(), 1);
    assert_eq!(
        hex(fingerprint.digest()),
        "b69a0678bdb63da2cb4eb8e7c9f8244723a016dc740fd9ddc3cef561f8531f9f"
    );
}

/// The fingerprint is SHA-256 of the canonical form: the digest that the
/// writer computes is the digest of the bytes.
#[test]
fn the_fingerprint_is_the_sha256_of_the_canonical_form() {
    let command = command();

    assert_eq!(
        command.fingerprint().digest(),
        Sha256::digest(command.canonical_bytes()).as_slice()
    );
    assert_eq!(
        command.fingerprint().digest().len(),
        START_COMMAND_FINGERPRINT_BYTES
    );
}

#[test]
fn two_equal_commands_have_one_fingerprint() {
    assert_eq!(command().fingerprint(), command().fingerprint());
}

/// Each element of the command changes the digest.
#[test]
fn each_element_of_the_command_changes_the_fingerprint() {
    type Change = fn(&mut StartCommandV1<'static>);
    let changes: [(&str, Change); 23] = [
        ("name", |c| c.name = "weekly_report"),
        ("definition_key", |c| c.definition_key = None),
        ("on_error", |c| c.on_error = "pause"),
        ("output_task_index", |c| c.output_task_index = None),
        ("success_policy", |c| {
            c.success_policy = Some(r#"{"cases":[{"required_indices":[0]}]}"#);
        }),
        ("a node less", |c| {
            let _removed = c.nodes.pop();
        }),
        ("task_index", |c| c.nodes[1].task_index = 2),
        ("node_id", |c| c.nodes[0].node_id = None),
        ("task_name", |c| c.nodes[0].task_name = "fetch_v2"),
        ("input", |c| c.nodes[0].input = r#"{"day":"2026-11-24"}"#),
        ("queue_name", |c| c.nodes[0].queue_name = "slow"),
        ("priority", |c| c.nodes[0].priority = 99),
        ("dependencies", |c| c.nodes[1].dependencies = "[]"),
        ("args_from", |c| c.nodes[1].args_from = None),
        ("workflow_context_from", |c| {
            c.nodes[1].workflow_context_from = None;
        }),
        ("allow_failed_dependencies", |c| {
            c.nodes[1].allow_failed_dependencies = true;
        }),
        ("join_type", |c| c.nodes[1].join_type = "any"),
        ("min_success", |c| c.nodes[1].min_success = Some(1)),
        ("task_options", |c| c.nodes[0].task_options = None),
        ("retention_class_key", |c| {
            c.nodes[0].retention_class_key = Some("standard_7d");
        }),
        ("is_subworkflow", |c| c.nodes[0].is_subworkflow = true),
        ("sub_definition_key", |c| {
            c.nodes[0].sub_definition_key = Some("tests.start_once.child.v1");
        }),
        ("sub_workflow_params", |c| {
            c.nodes[0].sub_workflow_params = Some("GIVEN");
        }),
    ];
    let original = command().fingerprint();
    for (element, change) in changes {
        let mut changed = command();
        change(&mut changed);
        assert_ne!(changed.fingerprint(), original, "{element}");
    }
}

/// A version-2 command: a `NONE` node that declares an action with task
/// options, an `ALL` node that declares an action with none, and an `ONLY`
/// node that tolerates node 0 of its dependencies 0 and 1 and declares no
/// action.
fn command_v2() -> StartCommandV2<'static> {
    StartCommandV2 {
        name: "nightly_report",
        definition_key: Some("tests.start_once.nightly.v1"),
        on_error: "fail",
        output_task_index: Some(1),
        success_policy: None,
        nodes: vec![
            StartNodeV2 {
                task_index: 0,
                node_id: Some("fetch"),
                task_name: "fetch",
                input: r#"{"day":"2026-11-23"}"#,
                queue_name: "default",
                priority: 100,
                dependencies: "[]",
                args_from: None,
                workflow_context_from: None,
                allow_failed_dependencies: "NONE",
                allow_failed_dependency_indices: None,
                join_type: "all",
                min_success: None,
                task_options: Some(r#"{"retry":"none"}"#),
                retention_class_key: Some("forever"),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: None,
                action: Some(StartNodeActionV2 {
                    task_name: "refund_fetch",
                    output_parameter: "fetched",
                    bound_arguments: r#"{"reason":"run did not complete"}"#,
                    queue_name: "billing",
                    priority: 10,
                    task_options: Some(r#"{"max_retries":3}"#),
                    retention_class_key: "forever",
                }),
            },
            StartNodeV2 {
                task_index: 1,
                node_id: Some("audit"),
                task_name: "audit",
                input: "{}",
                queue_name: "default",
                priority: 100,
                dependencies: "[]",
                args_from: None,
                workflow_context_from: None,
                allow_failed_dependencies: "ALL",
                allow_failed_dependency_indices: None,
                join_type: "all",
                min_success: None,
                task_options: None,
                retention_class_key: Some("forever"),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: None,
                action: Some(StartNodeActionV2 {
                    task_name: "close_audit",
                    output_parameter: "audit",
                    bound_arguments: "{}",
                    queue_name: "default",
                    priority: 100,
                    task_options: None,
                    retention_class_key: "standard_30d",
                }),
            },
            StartNodeV2 {
                task_index: 2,
                node_id: Some("report"),
                task_name: "report",
                input: "{}",
                queue_name: "default",
                priority: 50,
                dependencies: "[0,1]",
                args_from: Some(r#"{"rows":0}"#),
                workflow_context_from: Some(r#"["fetch"]"#),
                allow_failed_dependencies: "ONLY",
                allow_failed_dependency_indices: Some("[0]".to_owned()),
                join_type: "all",
                min_success: None,
                task_options: None,
                retention_class_key: Some("standard_30d"),
                is_subworkflow: false,
                sub_definition_key: None,
                sub_workflow_params: None,
                action: None,
            },
        ],
    }
}

/// The canonical form and the digest of a fixed version-2 command: version
/// `2`, per node the stored tolerance kind and list in place of the boolean
/// of version 1, and as element 19 the seven facts of the action (task
/// options as a text and as `null`) or `null` for no action.
#[test]
fn a_fixed_version_2_command_has_its_canonical_form_and_digest() {
    let command = command_v2();

    assert_eq!(
        String::from_utf8(command.canonical_bytes()).expect("UTF-8"),
        concat!(
            r#"[2,"nightly_report","tests.start_once.nightly.v1","fail",1,null,"#,
            r#"[[0,"fetch","fetch","{\"day\":\"2026-11-23\"}","default",100,"[]",null,null,"NONE",null,"#,
            r#""all",null,"{\"retry\":\"none\"}","forever",false,null,null,"#,
            r#"["refund_fetch","fetched","{\"reason\":\"run did not complete\"}","billing",10,"#,
            r#""{\"max_retries\":3}","forever"]],"#,
            r#"[1,"audit","audit","{}","default",100,"[]",null,null,"ALL",null,"#,
            r#""all",null,null,"forever",false,null,null,"#,
            r#"["close_audit","audit","{}","default",100,null,"standard_30d"]],"#,
            r#"[2,"report","report","{}","default",50,"[0,1]","{\"rows\":0}","[\"fetch\"]","ONLY","[0]","#,
            r#""all",null,null,"standard_30d",false,null,null,null]]]"#,
        )
    );
    let fingerprint = command.fingerprint();
    assert_eq!(fingerprint.version(), 2);
    assert_eq!(
        fingerprint.digest(),
        Sha256::digest(command.canonical_bytes()).as_slice()
    );
    assert_eq!(
        hex(fingerprint.digest()),
        "a3e53e892335ec0093a634e7bffa6925b03ed1767c70a11327acc93fd61cf392"
    );
}

/// The tolerance kind of a node and each tolerated index change the
/// version-2 digest.
#[test]
fn each_tolerated_index_changes_the_version_2_fingerprint() {
    type Change = fn(&mut StartCommandV2<'static>);
    let changes: [(&str, Change); 4] = [
        ("another tolerated index", |c| {
            c.nodes[2].allow_failed_dependency_indices = Some("[1]".to_owned());
        }),
        ("one more tolerated index", |c| {
            c.nodes[2].allow_failed_dependency_indices = Some("[0,1]".to_owned());
        }),
        ("the kind of the ONLY node", |c| {
            c.nodes[2].allow_failed_dependencies = "ALL";
            c.nodes[2].allow_failed_dependency_indices = None;
        }),
        ("the kind of a NONE node", |c| {
            c.nodes[0].allow_failed_dependencies = "ALL";
        }),
    ];
    let original = command_v2().fingerprint();
    for (element, change) in changes {
        let mut changed = command_v2();
        change(&mut changed);
        assert_ne!(changed.fingerprint(), original, "{element}");
    }
}

/// Each fact of an action and the presence of an action change the
/// version-2 digest.
#[test]
fn each_fact_of_an_action_changes_the_version_2_fingerprint() {
    type Change = fn(&mut StartCommandV2<'static>);
    fn action<'c>(command: &'c mut StartCommandV2<'static>) -> &'c mut StartNodeActionV2<'static> {
        command.nodes[0].action.as_mut().expect("node 0 declares")
    }
    let changes: [(&str, Change); 9] = [
        ("the task name", |c| action(c).task_name = "refund_other"),
        ("the output parameter", |c| {
            action(c).output_parameter = "rows";
        }),
        ("the bound arguments", |c| {
            action(c).bound_arguments = r#"{"reason":"another"}"#;
        }),
        ("the queue", |c| action(c).queue_name = "default"),
        ("the priority", |c| action(c).priority = 11),
        ("the task options", |c| action(c).task_options = None),
        ("the retention class", |c| {
            action(c).retention_class_key = "standard_30d";
        }),
        ("no action", |c| c.nodes[0].action = None),
        ("an action on a node with none", |c| {
            c.nodes[2].action = c.nodes[1].action.clone();
        }),
    ];
    let original = command_v2().fingerprint();
    for (element, change) in changes {
        let mut changed = command_v2();
        change(&mut changed);
        assert_ne!(changed.fingerprint(), original, "{element}");
    }
}

/// A start command fingerprints in its own version.
#[test]
fn a_start_command_fingerprints_in_its_version() {
    assert_eq!(
        StartCommand::V1(command()).fingerprint(),
        command().fingerprint()
    );
    assert_eq!(
        StartCommand::V2(command_v2()).fingerprint(),
        command_v2().fingerprint()
    );
}

/// A spec of one root task node that declares the action `undo_charge` with
/// the bound arguments `bound_arguments_json`.
fn declaring_spec(bound_arguments_json: &str) -> WorkflowSpec {
    WorkflowSpec {
        name: "fingerprint_declaration".to_owned(),
        definition_key: Some("tests.start_fingerprint.declaration.v1".to_owned()),
        tasks: vec![AnyNode {
            task_name: "charge".to_owned(),
            input_json: "{}".to_owned(),
            dependencies: Vec::new(),
            args_from: HashMap::new(),
            workflow_context_from: None,
            queue: Some("default".to_owned()),
            priority: Some(100),
            allow_failed_dependencies: FailedDependencyTolerance::None,
            join: JoinType::All,
            min_success: None,
            good_until: None,
            index: 0,
            node_id: Some("charge".to_owned()),
            task_options_json: None,
            is_subworkflow: false,
            sub_definition_key: None,
            sub_workflow_params: SubWorkflowParameters::NotGiven,
            action: NodeAction::Declared(ActionDeclaration::for_test(
                "undo_charge",
                bound_arguments_json,
                None,
            )),
        }],
        on_error: OnError::Fail,
        output_index: Some(0),
        success_policy: None,
    }
}

/// Starts `spec` as `workflow_id` with a new broker; its outcome.
async fn start_as(pool: &TestPool, spec: &WorkflowSpec, workflow_id: Uuid) -> ClientStartOutcome {
    let broker = PostgresBroker::from_test_url(pool.url(), crate::ClientFamily::Rust);
    let children = TestChildSpecs::empty();
    broker
        .start_client_workflow(
            &children.client_spec(spec),
            workflow_id,
            chrono::Utc::now(),
            SendTrace::NoCarrier,
            false,
            &children,
        )
        .await
        .expect("start")
}

/// A resend with the id of a start whose command differs only in the bound
/// arguments of the node's action answers that another command holds the
/// id: both commands take version 2, whose element 19 holds the arguments.
/// The same command answers that it exists.
#[tokio::test]
async fn a_resend_that_differs_only_in_its_declaration_is_another_command() {
    let pool = crate::test_support::migrated_pool().await;
    let workflow_id = Uuid::new_v4();
    let first = declaring_spec(r#"{"reason":"first"}"#);
    let other = declaring_spec(r#"{"reason":"second"}"#);

    assert_eq!(
        start_as(&pool, &first, workflow_id).await,
        ClientStartOutcome::Started
    );
    assert_eq!(
        start_as(&pool, &other, workflow_id).await,
        ClientStartOutcome::IdHeld(IdHolder::OtherCommand)
    );
    assert_eq!(
        start_as(&pool, &first, workflow_id).await,
        ClientStartOutcome::Exists(ExistingRun::SameCommand)
    );
}
