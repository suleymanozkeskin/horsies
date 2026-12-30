//! Pools behind the proxy that cuts connections.

use crate::test_support::fault_proxy::TaskFaultProxy;
use perennial_core_db::db::{CheckoutClass, CorePool};
use std::future::Future;
use std::sync::Arc;

/// Opens and warms the one plaintext connection of the proxy pool before a
/// fault is armed.
pub(crate) async fn warm_plaintext_proxy_pool(
    proxy: &TaskFaultProxy,
    db_url: &str,
) -> Arc<CorePool> {
    let pool = Arc::new(
        crate::broker::pools::session_core_pool_for_test_url_with_timeout(
            &proxy.plaintext_url_for(db_url),
            1,
            5,
        ),
    );
    let warm = pool
        .checkout_before(CheckoutClass::Batch, pool.caller_work_deadline())
        .await
        .expect("open the proxied connection before arming the fault");
    drop(warm);
    pool
}
