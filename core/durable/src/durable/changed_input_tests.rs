//! The detail of a quarantine whose cause is a changed input: it names the
//! changed fields for each step that stores an input, and never a value.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use uuid::Uuid;

use super::tests::DurableFixture;
use super::*;
use perennial_core_model::catalog::QuarantineReason;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::value_codec::{CodecContext, NoValueCodec, ValueCodec};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::workflow_engine::quarantine::{
    render_quarantine_detail, QuarantineDetail,
};

/// A step that stores an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stored {
    Queued,
    Inline,
    Database,
    Child,
    Published,
}

/// A codec that seals a value: the stored bytes are no JSON text.
struct Sealing;

impl ValueCodec for Sealing {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0xA5).collect()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.iter().map(|byte| byte ^ 0xA5).collect())
    }
}

/// Makes the call of `stored` with `input`.
async fn call(
    ctx: &mut DurableContext,
    stored: Stored,
    database: &DatabaseStepTarget,
    input: &'static str,
) -> Result<(), DurableBodyError> {
    let input = input.as_bytes().to_vec();
    match stored {
        Stored::Queued => {
            let _ = ctx
                .run_task(DurableTaskRequest::new("work.echo", input))
                .await?;
        }
        Stored::Inline => {
            let _ = ctx
                .inline_step(
                    "work.inline",
                    input,
                    InlineStepConfig::default(),
                    &[],
                    |_input| async { Ok(b"1".to_vec()) },
                )
                .await?;
        }
        Stored::Database => {
            let _ = ctx
                .database_step(
                    database,
                    "work.db",
                    input,
                    DatabaseStepConfig::default(),
                    &[],
                    |_tx| Box::pin(async { Ok(b"1".to_vec()) }),
                )
                .await?;
        }
        Stored::Child => {
            let _ = ctx
                .start_child(DurableChildRequest::new("dur.child", input))
                .await?;
        }
        Stored::Published => {
            ctx.publish("status", &input).await?;
        }
    }
    Ok(())
}

/// Runs one wake-up whose body makes the call of `stored` with `input`, and
/// then waits for a queued step.
async fn wake_up(
    fx: &DurableFixture,
    codec: Arc<dyn ValueCodec>,
    stored: Stored,
    input: &'static str,
) -> DurableTurnOutcome {
    let begun = fx.claim_and_begin(fx.parent_route_id, fx.parent_vid).await;
    let options = DurableRunOptions {
        codec,
        ..DurableRunOptions::for_test_url(fx.db.url())
    };
    let database = DatabaseStepTarget {
        pool: Arc::clone(&fx.pool),
        app_database: AppDatabaseName::parse("main_db").expect("a name"),
        ids: perennial_core_model::core::fault_seam::IdClock::Wall,
    };
    run_durable_wake_up(
        Arc::clone(&fx.pool),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| {
            Box::pin(async move {
                call(ctx, stored, &database, input).await?;
                if stored != Stored::Queued {
                    let _ = ctx
                        .run_task(DurableTaskRequest::new("work.echo", b"1".to_vec()))
                        .await?;
                }
                Ok(DurableBodyResult::Completed(b"1".to_vec()))
            })
        },
    )
    .await
    .expect("the wake-up runs")
    .outcome
}

/// The API text of the quarantine of `run`.
async fn detail_of(fx: &DurableFixture, run: Uuid) -> String {
    let stored = fx.quarantine_text(run).await;
    render_quarantine_detail(
        &QuarantineDetail::decode(stored.as_bytes())
            .unwrap_or_else(|cause| panic!("the stored detail {stored:?} decodes: {cause}")),
    )
}

/// Records the call of `stored` with `recorded`, replays it with `live`, and
/// gives the detail of the quarantine.
async fn detail_after_change(
    fx: &DurableFixture,
    codec: Arc<dyn ValueCodec>,
    stored: Stored,
    (recorded, live): (&'static str, &'static str),
) -> String {
    let run = fx.start_parent(b"{}").await;
    let first = wake_up(fx, Arc::clone(&codec), stored, recorded).await;
    assert!(
        matches!(first, DurableTurnOutcome::Suspend { .. }),
        "{stored:?}: {first:?}"
    );
    let _ = fx.complete_one_queued_task(b"\"done\"").await;
    let second = wake_up(fx, codec, stored, live).await;
    assert!(
        matches!(
            second,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepInputChanged,
                ..
            }
        ),
        "{stored:?}: {second:?}"
    );
    detail_of(fx, run).await
}

const RECORDED: &str = r#"{"order": "o-1", "lines": [{"sku": "s-1", "count": 1}], "gift": true}"#;
const LIVE: &str = r#"{"order": "o-1", "lines": [{"sku": "s-1", "count": 2}], "note": "secret"}"#;

#[tokio::test]
async fn a_changed_input_names_its_fields_for_each_step_that_stores_one() {
    for (stored, call) in [
        (
            Stored::Queued,
            "the task step \"work.echo\" has another input",
        ),
        (
            Stored::Inline,
            "the inline step \"work.inline\" has another input",
        ),
        (
            Stored::Database,
            "the database step \"work.db\" has another input",
        ),
        (
            Stored::Child,
            "the child run \"dur.child\" has another input",
        ),
        (
            Stored::Published,
            "the published value \"status\" is another value",
        ),
    ] {
        let fx = DurableFixture::new().await;
        let detail =
            detail_after_change(&fx, Arc::new(NoValueCodec), stored, (RECORDED, LIVE)).await;
        assert_eq!(
            detail,
            format!(
                "step 1: {call} than in the record. Changed: lines[0].count. New: note. \
                 Missing: gift."
            ),
            "{stored:?}"
        );
    }
}

/// The detail is plain text in the database, and the codec of the app seals
/// the input there. So the detail names the declared fields at the top, and
/// not a place inside them, which can be a key of a map.
#[tokio::test]
async fn the_detail_of_a_sealed_input_names_only_the_fields_at_its_top() {
    let fx = DurableFixture::new().await;
    let detail =
        detail_after_change(&fx, Arc::new(Sealing), Stored::Queued, (RECORDED, LIVE)).await;
    assert_eq!(
        detail,
        "step 1: the task step \"work.echo\" has another input than in the record. Changed: \
         lines. New: note. Missing: gift."
    );
}

#[tokio::test]
async fn an_input_with_the_same_values_in_another_text_says_so() {
    let fx = DurableFixture::new().await;
    let detail = detail_after_change(
        &fx,
        Arc::new(NoValueCodec),
        Stored::Queued,
        (r#"{"a": 1, "b": 2}"#, r#"{"b": 2, "a": 1}"#),
    )
    .await;
    assert_eq!(
        detail,
        "step 1: the task step \"work.echo\" has another input than in the record. No value \
         changed: only the JSON text did, for example the order of the fields or the form of a \
         number."
    );
}

/// The difference stands when the recorded input does not read: the run is
/// quarantined with the same reason, and the detail has no names.
#[tokio::test]
async fn a_recorded_input_that_does_not_read_leaves_the_difference_without_names() {
    let fx = DurableFixture::new().await;
    let run = fx.start_parent(b"{}").await;
    let first = wake_up(&fx, Arc::new(Sealing), Stored::Queued, RECORDED).await;
    assert!(matches!(first, DurableTurnOutcome::Suspend { .. }));
    let _ = fx.complete_one_queued_task(b"\"done\"").await;
    // The new build has no codec: it cannot read the sealed input.
    let second = wake_up(&fx, Arc::new(NoValueCodec), Stored::Queued, LIVE).await;
    assert!(
        matches!(
            second,
            DurableTurnOutcome::Quarantined {
                reason: QuarantineReason::StepInputChanged,
                ..
            }
        ),
        "{second:?}"
    );
    assert_eq!(
        detail_of(&fx, run).await,
        "step 1: the task step \"work.echo\" has another input than in the record. The changed \
         fields have no names: the recorded input did not read."
    );
}
