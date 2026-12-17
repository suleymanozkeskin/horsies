//! What the client does with a run ref of each kind. The traits are supertraits of the public sealed traits
//! [`RunRef`](crate::RunRef) and [`Repeatable`](crate::Repeatable): they live in a private module, so no program names
//! them, and a generic call of the client (`wait<R: RunRef>`) reaches the code of its kind through them.

use crate::calls::BoxedCall;
use crate::client::Client;
use crate::reasons::*;
use crate::runs::*;

/// The code of a run ref that depends on its kind (a task run, a durable-function run, a graph run).
pub trait RunOps: Sized {
    /// The name of the definition that the ref names; empty for a ref made by `of_id`.
    fn definition_name(&self) -> &str;
    /// The version of the workflow that the ref names; `None` for a task run and for a ref made by `of_id`.
    fn definition_version(&self) -> Option<u16>;
    /// The id of the run.
    fn to_run_id(&self) -> RunId;
    /// A ref of the same definition, with the same readers, for the run `id`.
    fn with_run(&self, id: &RunId) -> Self;
}

/// `Client::repeat` of a lost call: `O` is the outcome of the repeat.
pub trait RepeatOps<O>: Sized {
    fn repeat_with<'a>(self, client: &'a Client) -> BoxedCall<'a, O>
    where
        Self: 'a;
}

macro_rules! run_ops_impl {
    ($ref:ident < $($param:ident),* >, name: $name:ident, version: $version:expr) => {
        impl<$($param),*> RunOps for $ref<$($param),*> {
            fn definition_name(&self) -> &str {
                self.$name()
            }
            fn definition_version(&self) -> Option<u16> {
                $version(self)
            }
            fn to_run_id(&self) -> RunId {
                self.run_id()
            }
            fn with_run(&self, id: &RunId) -> Self {
                self.with_run_id(id)
            }
        }
    };
}

run_ops_impl!(TaskRunRef<In, T, E>, name: task_name, version: |_: &Self| None);
run_ops_impl!(DurableRunRef<In, T, E>, name: workflow_name, version: |this: &Self| Some(this.workflow_version()));
run_ops_impl!(GraphRunRef<In, T>, name: workflow_name, version: |this: &Self| Some(this.workflow_version()));
