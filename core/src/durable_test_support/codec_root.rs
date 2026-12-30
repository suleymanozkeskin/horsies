//! Helpers of the tests of `workflow_engine::port_tests::codec_root`.

use crate::durable_test_support::graph_harness::{
    plain_stored, GraphTestHarness, HarnessConfig, TaskHandlerOutcome, WorkflowSpecConfig,
};
use perennial_core_model::core::declarations::{EndHookDeadline, HookTargetSpec};
use perennial_core_model::core::value_codec::{CodecContext, CodecRoot, ValueCodec};
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphChildNodeSpec, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use std::collections::HashSet;
use std::sync::Mutex;
use uuid::Uuid;

pub(crate) const WRONG_ROOT_MARKER: &[u8] = b"decoded-with-another-root";

/// Frames a value with its root. Destroyed roots answer `None`.
#[derive(Default)]
pub(crate) struct TreeKeyCodec {
    destroyed: Mutex<HashSet<CodecRoot>>,
}

impl TreeKeyCodec {
    /// Destroys the key of `root`: every value that was encoded under it
    /// reads as erased.
    pub(crate) fn destroy(&self, root: CodecRoot) {
        self.destroyed
            .lock()
            .expect("the set of destroyed roots")
            .insert(root);
    }
}

impl ValueCodec for TreeKeyCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mut framed = context.root.to_text().into_bytes();
        framed.push(b':');
        framed.extend_from_slice(data);
        framed
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let destroyed = self.destroyed.lock().expect("the set of destroyed roots");
        if destroyed.contains(&context.root) {
            return None;
        }
        let mut prefix = context.root.to_text().into_bytes();
        prefix.push(b':');
        match data.strip_prefix(prefix.as_slice()) {
            Some(plain) => Some(plain.to_vec()),
            None => Some(WRONG_ROOT_MARKER.to_vec()),
        }
    }
}

pub(crate) async fn id_of(h: &GraphTestHarness, sql_text: &str, owner: Uuid) -> Uuid {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(sql_text, &[&owner])
        .await
        .expect("one row");
    row.get(0)
}

pub(crate) fn parent_with_child_graph(h: &mut GraphTestHarness) {
    h.register_builder("wf.tree_child", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "child_step",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h.register_builder("wf.tree_parent", 1, |_| {
        let mut child = GraphChildNodeSpec::new("wf.tree_child");
        child.static_input = Some(plain_stored(b"{}"));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::child(1, "child_call", child, vec![])],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
}

/// A harness whose child workflow `wf.child` has the run hook task `t.hook`.
pub(crate) async fn tree_harness() -> GraphTestHarness {
    let config = HarnessConfig::default()
        .with_task("t.hook", None)
        .with_workflow(WorkflowSpecConfig::graph("wf.tree_parent"))
        .with_workflow(WorkflowSpecConfig::graph("wf.tree_child").with_run_hook(
            HookTargetSpec::Task {
                task_name: "t.hook".to_owned(),
                deadline: EndHookDeadline::NoDeadline,
            },
        ));
    let mut h = GraphTestHarness::new(config).await;
    h.on_task("t.a", |_| {
        TaskHandlerOutcome::ok_bytes(b"\"step\"".to_vec())
    });
    h.on_task("t.hook", |_| {
        TaskHandlerOutcome::ok_bytes(b"\"hooked\"".to_vec())
    });
    parent_with_child_graph(&mut h);
    h
}

/// The ids of a driven tree: the root run, its child and the task run of the
/// child's run hook. The hook task run is a task run of a workflow run that
/// is not the root of its tree.
pub(crate) struct DrivenTree {
    pub(crate) root: Uuid,
    pub(crate) child: Uuid,
    pub(crate) hook_task: Uuid,
}

pub(crate) async fn drive_tree(h: &GraphTestHarness, codec: &TreeKeyCodec) -> DrivenTree {
    let root = h
        .start_graph_with_codec("wf.tree_parent", 1, b"{}", Some(codec))
        .await;
    let _ = h.drive_until_quiescent(Some(codec), 80).await;
    let child = id_of(
        h,
        "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
        root,
    )
    .await;
    let hook_task = id_of(
        h,
        "SELECT id FROM perennial.perennial_task_runs WHERE workflow_run_id = $1 AND origin = 6",
        child,
    )
    .await;
    assert_ne!(
        child, root,
        "the child workflow is not the root of its tree"
    );
    DrivenTree {
        root,
        child,
        hook_task,
    }
}
