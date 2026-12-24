//! The defaults that a send was made with, and the first try of a send in one statement.
//!
//! The options that a call leaves out come from the registry, and the pool remembers
//! them. The statement compares the remembered ones with the registry. When it writes
//! nothing, the send reads the registry and takes its options again, before the
//! transaction runs: no send stores an option of an old registration.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;

use crate::broker::enqueue_task::{NoticeDrain, SendMode, SendTaskBatchAnswer, SendTaskLineage};
use crate::broker::send_defaults_cache::TaskSendDefaults;
use crate::broker::send_in_one_statement::{
    send_in_one_statement, OneStatementRequest, OneStatementSend, StatementForm,
};
use crate::client::Connected;
use crate::core::history::enqueue::{OptionSource, PreparedTaskSend, TaskSendItem};
use crate::operations::wire::families::sends::resolve::task_send_defaults;
use crate::operations::CallSite;
use crate::refusal::{Failure, RefusalOf};

/// Which options of an item come from the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OptionSources {
    priority: OptionSource,
    retention: OptionSource,
}

/// The defaults that the items of one send were made with. All items name one task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MadeWith {
    defaults: TaskSendDefaults,
    sources: Vec<OptionSources>,
}

impl MadeWith {
    /// `defaults`, which filled the options that `items` left out. Pure.
    pub(crate) fn of<'a>(
        items: impl IntoIterator<Item = &'a TaskSendItem>,
        defaults: TaskSendDefaults,
    ) -> Self {
        let sources = items
            .into_iter()
            .map(|item| OptionSources {
                priority: item.priority_source,
                retention: item.retention_source,
            })
            .collect();
        Self { defaults, sources }
    }

    /// `items`, which were made with these defaults, made with `fresh`. An option that the
    /// caller gave stays. Pure.
    fn made_again(
        &self,
        items: &[PreparedTaskSend],
        fresh: &TaskSendDefaults,
    ) -> Vec<PreparedTaskSend> {
        items
            .iter()
            .zip(&self.sources)
            .map(|(item, sources)| {
                let mut item = item.clone();
                item.max_attempts = fresh.max_attempts;
                match sources.priority {
                    OptionSource::Caller => {}
                    OptionSource::Definition => {
                        item.priority = fresh.queue_priority(item.queue_override.as_deref());
                    }
                }
                match (sources.retention, fresh.retention_class_id) {
                    (OptionSource::Definition, Some(class_id)) => {
                        item.retention_class_id = class_id;
                    }
                    (OptionSource::Caller, _) | (OptionSource::Definition, None) => {}
                }
                item
            })
            .collect()
    }
}

/// What the first try of a send gave.
pub(super) enum FirstTry<'a> {
    /// The statement sent every item.
    Sent(SendTaskBatchAnswer),
    /// Nothing is sent: the transaction must send these items.
    ByTransaction(Cow<'a, [PreparedTaskSend]>),
}

/// `items` with the defaults that the registry has now. Items that their caller made with
/// no defaults of the registry stay as they are.
///
/// Errors: as [`task_send_defaults`].
pub(super) async fn with_fresh_defaults<'a>(
    on: &Connected,
    site: &CallSite,
    items: &'a [PreparedTaskSend],
    made_with: Option<&MadeWith>,
) -> Result<Cow<'a, [PreparedTaskSend]>, Failure> {
    let (Some(made_with), Some(first)) = (made_with, items.first()) else {
        return Ok(Cow::Borrowed(items));
    };
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    pools.main().send_defaults().forget(&first.task_name);
    let queues: Vec<&str> = items
        .iter()
        .filter_map(|item| item.queue_override.as_deref())
        .collect();
    let fresh = task_send_defaults(on, site.call, &first.task_name, &queues).await?;
    Ok(Cow::Owned(made_with.made_again(items, &fresh)))
}

/// Sends `items` in one statement, or gives them back for the transaction.
///
/// Errors: the failure of the statement; as [`with_fresh_defaults`].
pub(super) async fn first_try<'a>(
    on: &Connected,
    site: &CallSite,
    items: &'a [PreparedTaskSend],
    made_with: Option<&MadeWith>,
    lineage: Option<SendTaskLineage>,
) -> Result<FirstTry<'a>, Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let request = OneStatementRequest {
        items,
        made_with: made_with.map(|made_with| &made_with.defaults),
        lineage,
        mode: SendMode::Fresh,
        form: StatementForm::ByCount,
    };
    let drain = NoticeDrain::Pump(&pools);
    let sent = send_in_one_statement(pools.main(), on.statement_log(), drain, request)
        .await
        .map_err(|error| error.failure(site))?;
    match sent {
        OneStatementSend::Sent(answer) => Ok(FirstTry::Sent(answer)),
        OneStatementSend::NotWritten(why) => {
            tracing::debug!(
                ?why,
                "a send takes the transaction: the one statement wrote nothing"
            );
            with_fresh_defaults(on, site, items, made_with)
                .await
                .map(FirstTry::ByTransaction)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::history::enqueue::{prepare_task_send, PrepareSendConfig};
    use std::collections::HashMap;

    fn defaults(options_id: i32, factor: i16) -> TaskSendDefaults {
        TaskSendDefaults {
            options_id,
            max_attempts: factor,
            task_queue_priority: 10 * factor,
            named_queues: HashMap::new(),
            retention_class_id: Some(factor),
        }
    }

    #[test]
    fn a_send_made_again_takes_the_new_defaults_and_keeps_the_options_of_its_caller() {
        let left_out = TaskSendItem::new("t", 1, b"1".to_vec());
        let given = TaskSendItem {
            priority: 7,
            priority_source: OptionSource::Caller,
            retention_class_id: 9,
            retention_source: OptionSource::Caller,
            ..left_out.clone()
        };
        let items = [left_out, given];
        let made_with = MadeWith::of(&items, defaults(1, 1));
        let prepared: Vec<PreparedTaskSend> = items
            .iter()
            .map(|item| prepare_task_send(item, &PrepareSendConfig::default()).expect("a send"))
            .collect();
        let again = made_with.made_again(&prepared, &defaults(2, 3));
        let facts: Vec<(i16, i16, i16)> = again
            .iter()
            .map(|item| (item.max_attempts, item.priority, item.retention_class_id))
            .collect();
        assert_eq!(facts, [(3, 30, 3), (3, 7, 9)]);
        assert_eq!(again[0].request_digest, prepared[0].request_digest);
    }
}
