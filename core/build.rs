use std::path::Path;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=baseline/0001_schema.sql");
    println!("cargo:rerun-if-changed=baseline/0002_compact_checks.sql");
    println!("cargo:rerun-if-changed=../tools/compact-check/generate.py");

    let script = Path::new("../tools/compact-check/generate.py");
    if !script.is_file() {
        panic!(
            "compact-check generator missing at {}; cannot verify baseline/0002_compact_checks.sql",
            script.display()
        );
    }

    let output = Command::new("python3")
        .arg(script)
        .args([
            "--schema",
            "baseline/0001_schema.sql",
            "--out",
            "baseline/0002_compact_checks.sql",
            "--check",
        ])
        .output()
        .expect("failed to execute python3 to verify baseline/0002_compact_checks.sql");

    if !output.status.success() {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!(
            "core/baseline/0002_compact_checks.sql is out of date with \
             core/baseline/0001_schema.sql.\n\
             Regenerate it from the repository root with:\n  \
             python3 tools/compact-check/generate.py \
             --schema core/baseline/0001_schema.sql \
             --out core/baseline/0002_compact_checks.sql\n\
             stdout:\n{stdout}\nstderr:\n{stderr}"
        );
    }
}
