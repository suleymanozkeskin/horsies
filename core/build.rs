use std::path::Path;
use std::process::Command;

/// The schema that the generated baseline files are written from, relative
/// to the folder of the crate.
const SCHEMA: &str = "baseline/0001_schema.sql";

/// A baseline file that a tool writes from [`SCHEMA`].
struct GeneratedBaselineFile {
    /// The tool, relative to the root of the repository.
    tool: &'static str,
    /// The file, relative to the folder of the crate.
    file: &'static str,
}

/// The generated baseline files. The row rule tool reads the schema with
/// the parser of the compact CHECK tool.
const GENERATED_BASELINE_FILES: [GeneratedBaselineFile; 2] = [
    GeneratedBaselineFile {
        tool: "tools/compact-check/generate.py",
        file: "baseline/0002_compact_checks.sql",
    },
    GeneratedBaselineFile {
        tool: "tools/row-rules/generate.py",
        file: "baseline/0002_row_rules.sql",
    },
];

fn main() {
    println!("cargo:rerun-if-changed={SCHEMA}");
    for generated in &GENERATED_BASELINE_FILES {
        println!("cargo:rerun-if-changed={}", generated.file);
        println!("cargo:rerun-if-changed=../{}", generated.tool);
    }
    for generated in &GENERATED_BASELINE_FILES {
        verify(generated);
    }
}

/// Stops the build when `generated.file` is not the text that its tool writes
/// from [`SCHEMA`], or when the tool cannot run.
fn verify(generated: &GeneratedBaselineFile) {
    let file = generated.file;
    let tool = Path::new("..").join(generated.tool);
    if !tool.is_file() {
        panic!(
            "the tool {} is missing; cannot verify {file}",
            tool.display()
        );
    }

    let output = Command::new("python3")
        .arg(&tool)
        .args(["--schema", SCHEMA, "--out", file, "--check"])
        .output()
        .unwrap_or_else(|cause| panic!("failed to execute python3 to verify {file}: {cause}"));

    if !output.status.success() {
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        panic!(
            "core/{file} is out of date with core/{SCHEMA}.\n\
             Regenerate it from the repository root with:\n  \
             python3 {tool} --schema core/{SCHEMA} --out core/{file}\n\
             stdout:\n{stdout}\nstderr:\n{stderr}",
            tool = generated.tool,
        );
    }
}
