//! Operator-only client builder (no worker, no workflow code linked).

use perennial::{Client, Config, Database, Definitions};

pub fn exit_with(message: String) -> ! {
    eprintln!("{message}");
    std::process::exit(1)
}

pub fn build_app() -> Client {
    let url = match std::env::var("DATABASE_URL") {
        Ok(url) => url,
        Err(_) => exit_with("DATABASE_URL is not set".to_string()),
    };
    let database = Database::new(url);
    let config = Config::new(database);
    match Client::create(Definitions::new(), config) {
        Ok(app) => app,
        Err(invalid) => exit_with(format!("invalid Perennial config: {:?}", invalid.problems)),
    }
}
