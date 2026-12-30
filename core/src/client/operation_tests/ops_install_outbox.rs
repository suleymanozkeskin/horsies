//! The install of an outbox over a connection that breaks: the call is
//! idempotent, so it tries again.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;

use futures::FutureExt;
use serde_json::json;

use crate::client::operation_tests::wire_sends_test_support::{call, client_with};
use crate::client::operation_tests::wire_support::answered;
use perennial_core_model::core::config::app_databases::{
    AppDatabaseManifest, AppDatabasesManifest,
};
use perennial_core_operations::operations::commands::test_kit::defect_of;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::test_support::TestDatabase;

/// The app databases of a client that declares `orders` at `url`.
fn orders_at(url: &str) -> AppDatabasesManifest {
    let entry: AppDatabaseManifest = serde_json::from_value(json!({
        "kind": "SEPARATE",
        "database_url": url,
        "schema": "public",
        "relay_wake": { "kind": "LISTEN_ON_DATABASE_URL" },
    }))
    .expect("an entry of a separate database");
    AppDatabasesManifest::try_from(BTreeMap::from([("orders".to_owned(), entry)]))
        .expect("one separate database is a valid set")
}

/// The proxy drops the connection when the server answers that the queue index
/// was created: the reply of a statement of the install is lost.
#[tokio::test]
async fn an_install_whose_connection_is_lost_tries_again_and_installs_the_outbox() {
    let perennial = perennial_core_store::test_support::installed_database().await;
    let app = TestDatabase::create_empty().await;
    let proxy = TaskFaultProxy::start_for_url(app.url()).await;
    let client = client_with(
        perennial.url(),
        orders_at(&proxy.plaintext_url_for(app.url())),
    );
    proxy.arm(WireFaultRule::ResetOnNextReplyContaining(b"CREATE INDEX"));

    let args = json!({ "database": "orders" });
    let reply = AssertUnwindSafe(call(&client, "install_outbox", args, &[]))
        .catch_unwind()
        .await;

    let answer = reply
        .map(|reply| answered(reply).0["kind"].clone())
        .map_err(|payload| defect_of(payload).cause);
    assert_eq!(answer, Ok(json!("installed")));
    assert_eq!(client.repair_counts().transient_retried, 1);
    let _closed = client.close().await;
    app.drop().await;
    perennial.drop().await;
}
