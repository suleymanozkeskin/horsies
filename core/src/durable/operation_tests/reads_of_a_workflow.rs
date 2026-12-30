//! The reads of a workflow run on a database.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::workflow_world::{durable_turn, name_of, named, publishes_one, run_id, world, yields};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode, WorkflowRunState};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
};
use perennial_core_model::refusal::{CallField, NameKind, RefusalKind};
use perennial_core_operations::operations::reads::answers::{EndHooksAnswer, PublishedRead};
use perennial_core_operations::operations::reads::definition::{
    ReadWorkflowDefinition, WorkflowOfRun,
};
use perennial_core_operations::operations::reads::history::ReadHistory;
use perennial_core_operations::operations::reads::hooks::{ReadRunEndHooks, ReadStepEndHooks};
use perennial_core_operations::operations::reads::input::ReadWorkflowInput;
use perennial_core_operations::operations::reads::paging::PageAsked;
use perennial_core_operations::operations::reads::paging::{
    cursor_at, history_cursor_at, ListKind,
};
use perennial_core_operations::operations::reads::published::ReadWorkflowPublished;
use perennial_core_operations::operations::reads::state::ReadWorkflowState;
use perennial_core_operations::operations::reads::steps::{ReadStep, ReadSteps};
use perennial_core_operations::operations::reads::target::ExpectedDefinition;
use perennial_core_operations::operations::reads::tests::support::{
    connect_app, refusal_of, run, ErasableCodec, NO_RUN,
};
use perennial_core_operations::operations::wire::families::reads::{
    PageSize, StepAddress, StepDefinition,
};
use perennial_core_store::broker::workflow_history::{HistoryPosition, HistorySource};
use perennial_core_store::broker::workflow_reads::StepSelector;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::workflow_engine::expected_run::ExpectedForm;

fn invalid(code: InvalidCallCode, field: CallField) -> RefusalKind {
    RefusalKind::InvalidCall { code, field }
}

fn first_page(size: usize) -> PageAsked {
    PageAsked {
        size: PageSize::new(size).expect("a page size inside its bound"),
        after: None,
    }
}

#[tokio::test]
async fn a_state_read_of_a_workflow_run_answers_its_detail_and_checks_the_definition() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let state = |expected| ReadWorkflowState {
        run: run_id(id),
        expected,
        form: ExpectedForm::Any,
    };
    let detail = run(&on, state(ExpectedDefinition::Any))
        .await
        .expect("the state");
    assert_eq!(detail.run.workflow_name, "dur.w");
    assert_eq!(detail.run.state, WorkflowRunState::Active);
    assert!(run(&on, state(named("dur.w"))).await.is_ok());
    let kind = refusal_of(&on, state(named("wf.main"))).await;
    let RefusalKind::RunOfAnotherDefinition { found } = kind else {
        panic!("expected RunOfAnotherDefinition, got {kind:?}");
    };
    assert_eq!(found.kind, NameKind::Workflow);
    assert_eq!(found.name.as_str(), "dur.w");
    h.teardown().await;
}

#[tokio::test]
async fn a_state_read_of_an_unknown_run_is_run_not_found_and_of_a_fresh_id_may_still_commit() {
    let (h, on) = world().await;
    let read = |id| ReadWorkflowState {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    };
    assert_eq!(
        refusal_of(&on, read(NO_RUN)).await,
        RefusalKind::RunNotFound
    );
    let fresh = mint_workflow_id().expect("an id");
    assert_eq!(
        refusal_of(&on, read(fresh)).await,
        RefusalKind::RunNotFoundMayStillCommit
    );
    h.teardown().await;
}

/// The read of the definition of a run decodes no value. The state holds the
/// output of the run, so the state needs the codec.
#[tokio::test]
async fn a_client_with_no_codec_reads_which_workflow_a_run_is_a_run_of_and_not_its_state() {
    let (h, no_codec) = world().await;
    let codec = ErasableCodec::new();
    let id = h
        .start_graph_with_codec("dur.w", 1, b"{}", Some(codec.as_ref()))
        .await;
    let context = CodecContext::new(CodecRole::Output, CodecRoot::workflow_run(id));
    let output = encode_stored_bytes(Some(codec.as_ref()), b"1", &context, None)
        .expect("the codec encodes the output");
    let _ = perennial_core_store::test_support::connect(h.db.url())
        .await
        .query_one(
            "SELECT write_status \
             FROM perennial.perennial_end_workflow_run($1, $2, 7::smallint, NULL, NULL, 0, $3)",
            &[&id, &h.workflow_class_id, &output],
        )
        .await
        .expect("end the run with its output");
    let found = run(&no_codec, ReadWorkflowDefinition { run: run_id(id) })
        .await
        .expect("the definition of the run");
    assert_eq!(
        found,
        WorkflowOfRun {
            workflow_name: "dur.w".to_owned(),
            version: 1,
            form: WorkflowForm::DurableFunction,
        }
    );
    let state = ReadWorkflowState {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    };
    assert_eq!(
        refusal_of(&no_codec, state).await,
        RefusalKind::Deploy(DeployCode::ValueCodecRefused)
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_definition_of_an_unknown_run_is_not_found_and_of_a_fresh_id_may_still_commit() {
    let (h, on) = world().await;
    let read = |id| ReadWorkflowDefinition { run: run_id(id) };
    assert_eq!(
        refusal_of(&on, read(NO_RUN)).await,
        RefusalKind::RunNotFound
    );
    let fresh = mint_workflow_id().expect("an id");
    assert_eq!(
        refusal_of(&on, read(fresh)).await,
        RefusalKind::RunNotFoundMayStillCommit
    );
    h.teardown().await;
}

#[tokio::test]
async fn an_input_read_answers_the_plain_bytes_and_refuses_an_erased_key_and_an_unknown_run() {
    let (h, _plain) = world().await;
    let codec = ErasableCodec::new();
    let id = h
        .start_graph_with_codec("dur.w", 1, b"{\"n\":3}", Some(codec.as_ref()))
        .await;
    let on = connect_app(h.db.url(), Arc::clone(&codec) as Arc<dyn ValueCodec>).await;
    let input = |id| ReadWorkflowInput {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    };
    assert_eq!(
        run(&on, input(id)).await.expect("the input").as_bytes(),
        b"{\"n\":3}"
    );
    codec.erase();
    assert_eq!(refusal_of(&on, input(id)).await, RefusalKind::ValueErased);
    assert_eq!(
        refusal_of(&on, input(NO_RUN)).await,
        RefusalKind::RunNotFound
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_steps_read_pages_the_steps_in_order_and_ends_with_no_cursor() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let steps = |page| ReadSteps {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        page,
    };
    let first = run(&on, steps(first_page(2))).await.expect("page 1");
    assert_eq!(first.items.len(), 2);
    assert_eq!(first.items[0].step_seq, 1);
    let cursor = first.next.expect("one step remains");
    let second = run(
        &on,
        steps(PageAsked {
            size: PageSize(2),
            after: Some(cursor),
        }),
    )
    .await
    .expect("page 2");
    assert_eq!(second.items.len(), 1);
    assert_eq!(second.items[0].step_seq, 3);
    assert_eq!(second.next, None);
    h.teardown().await;
}

#[tokio::test]
async fn a_graph_run_counts_steps_from_one_in_reads_and_refuses_step_zero() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let all = run(
        &on,
        ReadSteps {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            page: first_page(10),
        },
    )
    .await
    .expect("the graph steps");
    let seqs: Vec<i32> = all.items.iter().map(|item| item.step_seq).collect();
    assert_eq!(seqs, vec![1, 2, 3]);
    let by_seq = |seq: i32| ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::BySeq(seq)),
        definition: StepDefinition::Task(name_of("t.a")),
    };
    let first = run(&on, by_seq(1)).await.expect("step 1");
    assert_eq!(first.step_seq, 1);
    assert_eq!(first.node_id.as_deref(), Some("a"));
    assert_eq!(
        refusal_of(&on, by_seq(0)).await,
        RefusalKind::StepNotInGraph
    );
    let durable = h.start_graph("dur.w", 1, b"{}").await;
    assert_eq!(
        refusal_of(
            &on,
            ReadStep {
                run: run_id(durable),
                expected: ExpectedDefinition::Any,
                form: ExpectedForm::Any,
                step: StepAddress(StepSelector::BySeq(0)),
                definition: StepDefinition::Task(name_of("t.a")),
            }
        )
        .await,
        RefusalKind::StepNotRecordedYet
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_steps_read_refuses_a_cursor_of_another_list_and_an_unbuilt_graph() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    let steps = |page| ReadSteps {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        page,
    };
    assert_eq!(
        refusal_of(&on, steps(first_page(5))).await,
        RefusalKind::GraphNotBuiltYet
    );
    let events = PageAsked {
        size: PageSize(1),
        after: Some(history_cursor_at(HistoryPosition {
            at_micros: 1,
            source: HistorySource::StoredEvent,
            id: 1,
        })),
    };
    assert_eq!(
        refusal_of(&on, steps(events)).await,
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_step_read_answers_a_node_and_refuses_an_unknown_node_and_another_definition() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let step = |node: &str, definition: StepDefinition| ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::ByNodeId(node.to_owned())),
        definition,
    };
    let record = run(&on, step("a", StepDefinition::Task(name_of("t.a"))))
        .await
        .expect("the step");
    assert_eq!(record.node_id.as_deref(), Some("a"));
    assert_eq!(
        refusal_of(&on, step("zzz", StepDefinition::Task(name_of("t.a")))).await,
        RefusalKind::StepNotInGraph
    );
    assert_eq!(
        refusal_of(&on, step("a", StepDefinition::Task(name_of("t.b")))).await,
        invalid(InvalidCallCode::StepOfAnotherDefinition, CallField::Step)
    );
    assert_eq!(
        refusal_of(&on, step("a", StepDefinition::Workflow(name_of("wf.main")))).await,
        invalid(InvalidCallCode::StepOfAnotherDefinition, CallField::Step)
    );
    h.teardown().await;
}

/// The node of a graph names its definition before it runs, so a read by
/// another definition is refused then too.
#[tokio::test]
async fn a_node_that_did_not_run_yet_is_a_step_of_its_own_definition_only() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    let _built = h.pump_one_wake_up(None).await.expect("build wake-up");
    let last_node = |definition: StepDefinition| ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::ByNodeId("c".to_owned())),
        definition,
    };
    let own = run(&on, last_node(StepDefinition::Task(name_of("t.c"))))
        .await
        .expect("the step");
    assert_eq!((own.node_id.as_deref(), own.task_run_id), (Some("c"), None));
    for other in [
        last_node(StepDefinition::Task(name_of("t.a"))),
        last_node(StepDefinition::Workflow(name_of("wf.main"))),
    ] {
        assert_eq!(
            refusal_of(&on, other).await,
            invalid(InvalidCallCode::StepOfAnotherDefinition, CallField::Step)
        );
    }
    h.teardown().await;
}

/// A step that runs no task and no workflow is a step of no definition. A read
/// that gave its value would give it as the output of the definition that the
/// call names.
#[tokio::test]
async fn a_step_that_runs_no_definition_is_no_step_of_the_definition_that_the_call_names() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, publishes_one).await;
    for definition in [
        StepDefinition::Task(name_of("t.a")),
        StepDefinition::Workflow(name_of("dur.w")),
        StepDefinition::Signal(name_of("ask")),
    ] {
        let published = ReadStep {
            run: run_id(id),
            expected: ExpectedDefinition::Any,
            form: ExpectedForm::Any,
            step: StepAddress(StepSelector::BySeq(1)),
            definition: definition.clone(),
        };
        assert_eq!(
            refusal_of(&on, published).await,
            invalid(InvalidCallCode::StepOfAnotherDefinition, CallField::Step),
            "{definition:?}"
        );
    }
    h.teardown().await;
}

#[tokio::test]
async fn a_step_read_before_the_graph_is_built_is_graph_not_built_yet() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    let read = ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(StepSelector::ByNodeId("a".to_owned())),
        definition: StepDefinition::Task(name_of("t.a")),
    };
    assert_eq!(refusal_of(&on, read).await, RefusalKind::GraphNotBuiltYet);
    h.teardown().await;
}

#[tokio::test]
async fn a_step_read_of_a_durable_function_run_takes_a_number_and_refuses_a_node_id() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let step = |selector| ReadStep {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(selector),
        definition: StepDefinition::Task(name_of("t.a")),
    };
    assert_eq!(
        refusal_of(&on, step(StepSelector::ByNodeId("a".to_owned()))).await,
        invalid(InvalidCallCode::NodeIdOnDurableFunctionRun, CallField::Step)
    );
    assert_eq!(
        refusal_of(&on, step(StepSelector::BySeq(1))).await,
        RefusalKind::StepNotRecordedYet
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_end_hooks_of_an_open_run_are_not_started_and_those_of_an_ended_run_are_listed() {
    let (h, on) = world().await;
    let id = h.start_graph("wf.main", 1, b"{}").await;
    h.drive_until_quiescent(None, 20).await;
    let run_hooks = ReadRunEndHooks {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    };
    assert_eq!(
        run(&on, run_hooks).await.expect("the hooks"),
        EndHooksAnswer::Started(Vec::new())
    );
    let open = h.start_graph("dur.w", 1, b"{}").await;
    let open_hooks = ReadRunEndHooks {
        run: run_id(open),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
    };
    assert_eq!(
        run(&on, open_hooks).await.expect("the hooks"),
        EndHooksAnswer::SubjectNotEnded
    );
    h.teardown().await;
}

#[tokio::test]
async fn the_end_hooks_of_a_step_refuse_each_address_that_names_no_step() {
    let (h, on) = world().await;
    let graph = h.start_graph("wf.main", 1, b"{}").await;
    let hooks = |run, step| ReadStepEndHooks {
        run: run_id(run),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        step: StepAddress(step),
    };
    assert_eq!(
        refusal_of(&on, hooks(graph, StepSelector::ByNodeId("a".to_owned()))).await,
        RefusalKind::GraphNotBuiltYet
    );
    h.drive_until_quiescent(None, 20).await;
    assert_eq!(
        refusal_of(&on, hooks(graph, StepSelector::ByNodeId("zzz".to_owned()))).await,
        RefusalKind::StepNotInGraph
    );
    let durable = h.start_graph("dur.w", 1, b"{}").await;
    assert_eq!(
        refusal_of(&on, hooks(durable, StepSelector::ByNodeId("a".to_owned()))).await,
        invalid(InvalidCallCode::NodeIdOnDurableFunctionRun, CallField::Step)
    );
    assert_eq!(
        refusal_of(&on, hooks(durable, StepSelector::BySeq(4))).await,
        RefusalKind::StepNotRecordedYet
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_history_read_pages_the_events_and_refuses_a_cursor_of_another_list() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    durable_turn(&h, yields).await;
    h.command_applies(
        id,
        perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction::Pause,
    )
    .await;
    let history = |page| ReadHistory {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        page,
    };
    let all = run(&on, history(first_page(1_000)))
        .await
        .expect("the history");
    assert!(all.items.len() >= 2, "the start and the pause are events");
    assert_eq!(all.next, None);
    let one = run(&on, history(first_page(1))).await.expect("page 1");
    assert_eq!(one.items.len(), 1);
    let next = one.next.expect("more events follow");
    let rest = run(
        &on,
        history(PageAsked {
            size: PageSize(1_000),
            after: Some(next),
        }),
    )
    .await
    .expect("the rest");
    assert_eq!(rest.items.len(), all.items.len() - 1);
    let steps_cursor = PageAsked {
        size: PageSize(1),
        after: Some(cursor_at(ListKind::Steps, 1)),
    };
    assert_eq!(
        refusal_of(&on, history(steps_cursor)).await,
        invalid(InvalidCallCode::CursorOfAnotherList, CallField::After)
    );
    assert_eq!(
        refusal_of(
            &on,
            ReadHistory {
                run: run_id(NO_RUN),
                expected: ExpectedDefinition::Any,
                form: ExpectedForm::Any,
                page: first_page(1),
            }
        )
        .await,
        RefusalKind::RunNotFound
    );
    h.teardown().await;
}

#[tokio::test]
async fn a_published_read_names_the_value_a_workflow_run_published_or_has_not_yet() {
    let (h, on) = world().await;
    let id = h.start_graph("dur.w", 1, b"{}").await;
    let read = |value: &str| ReadWorkflowPublished {
        run: run_id(id),
        expected: ExpectedDefinition::Any,
        form: ExpectedForm::Any,
        value: name_of(value),
    };
    assert_eq!(
        run(&on, read("status")).await.expect("the read"),
        PublishedRead::NotPublishedYet
    );
    durable_turn(&h, publishes_one).await;
    match run(&on, read("status")).await.expect("the read") {
        PublishedRead::Published(fact) => {
            assert_eq!(fact.value.as_bytes(), b"\"one\"");
            assert_eq!(fact.publish_count, 1);
        }
        PublishedRead::NotPublishedYet => panic!("published"),
    }
    assert_eq!(
        refusal_of(&on, read("nothing")).await,
        invalid(
            InvalidCallCode::PublishedValueNotDeclared,
            CallField::Published
        )
    );
    assert_eq!(
        refusal_of(
            &on,
            ReadWorkflowPublished {
                run: run_id(NO_RUN),
                expected: ExpectedDefinition::Any,
                form: ExpectedForm::Any,
                value: name_of("status"),
            }
        )
        .await,
        RefusalKind::RunNotFound
    );
    h.teardown().await;
}
