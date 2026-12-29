//! The docs hold the app as shared state of a web service
//! (`Arc<Client>` in the router state of axum), which needs the client to be
//! `Send` and `Sync`.

fn assert_send_and_sync<T: Send + Sync>() {}

#[test]
fn the_app_is_send_and_sync() {
    assert_send_and_sync::<perennial::Client>();
    assert_send_and_sync::<std::sync::Arc<perennial::Client>>();
}
