use perennial::{Client, Config, Database, InvalidConfig};

use super::workers::definitions;

/// Sender / operator client with no local worker, used from another host to drain workers,
/// inspect attempt crashes, and monitor fleet health.
pub fn create_ops_client(database_url: &str) -> Result<Client, InvalidConfig> {
    let db = Database::new(database_url);
    let config = Config::new(db);
    Client::create(definitions(), config)
}
