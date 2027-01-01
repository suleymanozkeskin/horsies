//! The tests of `broker::outbox` that use the layer operations.

use crate::client_calls::refusal_of::stored_code::{stored_code_in_test, StoredRefusalCode};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::call_name::CallName;
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::{BATCH_ITEM_MAXIMUM, TEXT_FORM_MAX_DEFERRED_CALL};
use perennial_core_model::refusal::CallField;
use perennial_core_store::broker::outbox::{
    CallerCommandKind, DeferredCallRecord, DeferredCallStorage, DeferredRunEntry, DeferredVerb,
    Keying, RunDefinition,
};
use perennial_core_store::history::identity::uuid7::mint_task_id;

#[test]
fn deferred_call_record_text_round_trip_up_to_1000_items_within_32kib() {
    let db = AppDatabaseName::parse("billing").expect("valid db name");
    let cmd_id = mint_task_id().expect("mint cmd id");
    let mut entries = Vec::with_capacity(BATCH_ITEM_MAXIMUM);
    for _ in 0..BATCH_ITEM_MAXIMUM {
        entries.push(DeferredRunEntry::in_class(
            mint_task_id().expect("mint run id"),
            7_i16,
        ));
    }
    let record = DeferredCallRecord {
        app_database: db.clone(),
        storage: DeferredCallStorage::SeparateAppOutbox,
        verb: DeferredVerb::of(CallerCommandKind::TaskSendBatch, Keying::Unkeyed),
        command_id: cmd_id,
        caller_transaction: None,
        run_entries: entries,
        definition: RunDefinition::Task {
            task_name: "billing_task".to_owned(),
        },
    };
    let text = record.to_text().expect("encode 1000-item held call");
    assert!(text.starts_with("dc_"), "expected dc_ prefix: {text}");
    assert!(
        text.len() <= TEXT_FORM_MAX_DEFERRED_CALL,
        "1000-item DeferredCall text len {} exceeded 32 KiB",
        text.len()
    );
    let decoded = DeferredCallRecord::parse(&text).expect("decode held call");
    assert_eq!(decoded, record);

    let other_db = AppDatabaseName::parse("orders").expect("valid db name");
    let err = decoded
        .verify_app_database(&other_db)
        .expect_err("must reject mismatched app database");
    assert_eq!(
        stored_code_in_test(err, CallName::Send),
        Some(StoredRefusalCode::InvalidCall {
            code: InvalidCallCode::CallOfAnotherDatabase,
            field: CallField::Call,
        })
    );
}
