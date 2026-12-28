//! Runs one generated case on the Rust test runtime and writes its observation JSON.
//!
//! Usage: generated-driver --case CASE.json --out OBSERVATION.json

use std::process::ExitCode;

use perennial_e2e::generated::case_model::{canonical_json, parse_case};
use perennial_e2e::generated::run_case::run_case;

fn argument(args: &[String], name: &str) -> Option<String> {
    let mut iter = args.iter();
    while let Some(item) = iter.next() {
        if item == name {
            return iter.next().cloned();
        }
    }
    None
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(case_path) = argument(&args, "--case") else {
        eprintln!("generated-driver: --case FILE is required");
        return ExitCode::from(2);
    };
    let Some(out_path) = argument(&args, "--out") else {
        eprintln!("generated-driver: --out FILE is required");
        return ExitCode::from(2);
    };
    let text = match std::fs::read_to_string(&case_path) {
        Ok(text) => text,
        Err(cause) => {
            eprintln!("generated-driver: cannot read {case_path}: {cause}");
            return ExitCode::from(2);
        }
    };
    let case = match parse_case(&text) {
        Ok(case) => case,
        Err(cause) => {
            eprintln!("generated-driver: cannot parse {case_path}: {cause}");
            return ExitCode::from(2);
        }
    };
    if matches!(
        case.runtime,
        perennial_e2e::generated::case_model::Runtime::Live
    ) {
        let Some(plan_path) = argument(&args, "--live-plan") else {
            eprintln!("generated-driver: a live case needs --live-plan FILE");
            return ExitCode::from(2);
        };
        let plan_text = match std::fs::read_to_string(&plan_path) {
            Ok(text) => text,
            Err(cause) => {
                eprintln!("generated-driver: cannot read {plan_path}: {cause}");
                return ExitCode::from(2);
            }
        };
        let plan: serde_json::Value = match serde_json::from_str(&plan_text) {
            Ok(plan) => plan,
            Err(cause) => {
                eprintln!("generated-driver: cannot parse {plan_path}: {cause}");
                return ExitCode::from(2);
            }
        };
        return match perennial_e2e::generated::live::run_live_case(&case, &plan).await {
            Ok(value) => {
                let text = canonical_json(&value);
                if let Err(cause) = std::fs::write(&out_path, text) {
                    eprintln!("generated-driver: cannot write {out_path}: {cause}");
                    return ExitCode::from(1);
                }
                ExitCode::SUCCESS
            }
            Err(cause) => {
                eprintln!("generated-driver: {cause}");
                ExitCode::from(1)
            }
        };
    }
    match run_case(&case).await {
        Ok(value) => {
            let text = canonical_json(&value);
            if let Err(cause) = std::fs::write(&out_path, text) {
                eprintln!("generated-driver: cannot write {out_path}: {cause}");
                return ExitCode::from(1);
            }
            ExitCode::SUCCESS
        }
        Err(cause) => {
            eprintln!("generated-driver: {cause}");
            ExitCode::from(1)
        }
    }
}
