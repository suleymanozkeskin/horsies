//! The live worker of the standard programs: serves the program that `PERENNIAL_PROGRAM` names, on the database of
//! `DATABASE_URL`. The program name is an environment variable, not an argument, because the child processes of the
//! worker start this binary again with arguments of their own.

use std::process::ExitCode;

use perennial::Client;
use standard_programs::{durable_order, graph_fanout, keyed_send, quick_start};

const PROGRAM_VARIABLE: &str = "PERENNIAL_PROGRAM";
const EXIT_STOPPED: u8 = 0;
const EXIT_FAILED: u8 = 1;
const EXIT_USAGE: u8 = 2;

/// The programs that have a worker. `operator_repair` has none: it is an operator-only client.
enum Program {
    QuickStart,
    KeyedSend,
    DurableOrder,
    GraphFanout,
}

impl Program {
    fn parse(name: &str) -> Option<Program> {
        match name {
            "quick_start" => Some(Program::QuickStart),
            "keyed_send" => Some(Program::KeyedSend),
            "durable_order" => Some(Program::DurableOrder),
            "graph_fanout" => Some(Program::GraphFanout),
            _ => None,
        }
    }

    /// Builds the client of the program. A worker child process does not return from the build.
    fn build_app(&self) -> Client {
        match self {
            Program::QuickStart => quick_start::main::build_app(),
            Program::KeyedSend => keyed_send::app::build_app(),
            Program::DurableOrder => durable_order::app::build_app(),
            Program::GraphFanout => graph_fanout::app::build_app(),
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let name = match std::env::var(PROGRAM_VARIABLE) {
        Ok(name) => name,
        Err(cause) => {
            eprintln!("{PROGRAM_VARIABLE}: {cause}");
            return ExitCode::from(EXIT_USAGE);
        }
    };
    let Some(program) = Program::parse(&name) else {
        eprintln!(
            "{PROGRAM_VARIABLE}: {name:?} is not quick_start, keyed_send, durable_order or graph_fanout"
        );
        return ExitCode::from(EXIT_USAGE);
    };
    let app = program.build_app();
    let served = app.serve().await;
    app.close().await;
    match served {
        Ok(stopped) => {
            println!("worker stopped: {}", stopped.cause);
            ExitCode::from(EXIT_STOPPED)
        }
        Err(reason) => {
            eprintln!("worker not served: {reason:?}");
            ExitCode::from(EXIT_FAILED)
        }
    }
}
