//! The set of generated Python files, and how they are written and checked.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use perennial_core::events::EVENT_CONTRACT;

use crate::catalogs::{
    render_catalog_module, render_package_init, CATALOG_FOLDER, CATALOG_MODULE_FILE,
};
use crate::check_rules::{render_check_rules_module, CHECK_RULES_MODULE_FILE};
use crate::core_stub::{render_core_stub, CORE_STUB_FILE};
use crate::defaults::{render_defaults_module, DEFAULTS_MODULE_FILE};
use crate::events::{render_events_module, EVENTS_MODULE_FILE};
use crate::producer_metrics::{render_producer_metrics_module, PRODUCER_METRICS_MODULE_FILE};
use crate::python_text::GENERATED_HEADER;
use crate::wire_common::{render_wire_common_module, WIRE_COMMON_MODULE_FILE};
use crate::wire_context::{render_wire_context_module, WIRE_CONTEXT_MODULE_FILE};
use crate::wire_ops::{render_wire_ops_module, WIRE_OPS_MODULE_FILE};
use crate::wire_test_runtime::{render_wire_test_runtime_module, WIRE_TEST_RUNTIME_MODULE_FILE};

/// Most entries read from `_catalog/`. A folder with more is refused.
pub const MAX_CATALOG_FOLDER_ENTRIES: usize = 1_024;

/// One generated file, relative to the package folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeneratedFile {
    pub relative_path: PathBuf,
    pub text: String,
}

/// What a file operation was doing when it failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileOperation {
    Read,
    Write,
    CreateFolder,
    ListFolder,
    Remove,
}

/// Why writing or checking stopped.
#[derive(Debug)]
pub enum CodegenError {
    Io {
        path: PathBuf,
        operation: FileOperation,
        cause: std::io::Error,
    },
    TooManyEntries {
        folder: PathBuf,
        bound: usize,
    },
}

impl std::fmt::Display for CodegenError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io {
                path,
                operation,
                cause,
            } => write!(
                formatter,
                "{operation:?} of {} failed: {cause}",
                path.display()
            ),
            Self::TooManyEntries { folder, bound } => write!(
                formatter,
                "{} has more than {bound} entries; it is not scanned",
                folder.display()
            ),
        }
    }
}

/// What `check` found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CheckReport {
    Current,
    Stale {
        differing: Vec<PathBuf>,
        missing: Vec<PathBuf>,
        extra: Vec<PathBuf>,
    },
}

/// What `write` did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteReport {
    pub written: usize,
    pub removed: Vec<PathBuf>,
}

const MODULE_NAMES: &[&str] = &[
    "catalog",
    "check_rules",
    "defaults",
    "events",
    "producer_metrics",
    "wire_common",
    "wire_context",
    "wire_ops",
    "wire_test_runtime",
];

/// Every generated file, in a fixed order.
pub fn render_all() -> Vec<GeneratedFile> {
    let catalog = Path::new(CATALOG_FOLDER);
    vec![
        GeneratedFile {
            relative_path: catalog.join("__init__.py"),
            text: render_package_init(MODULE_NAMES),
        },
        GeneratedFile {
            relative_path: catalog.join(CATALOG_MODULE_FILE),
            text: render_catalog_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(CHECK_RULES_MODULE_FILE),
            text: render_check_rules_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(DEFAULTS_MODULE_FILE),
            text: render_defaults_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(WIRE_COMMON_MODULE_FILE),
            text: render_wire_common_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(WIRE_OPS_MODULE_FILE),
            text: render_wire_ops_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(WIRE_CONTEXT_MODULE_FILE),
            text: render_wire_context_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(WIRE_TEST_RUNTIME_MODULE_FILE),
            text: render_wire_test_runtime_module(),
        },
        GeneratedFile {
            relative_path: catalog.join(EVENTS_MODULE_FILE),
            text: render_events_module(&EVENT_CONTRACT),
        },
        GeneratedFile {
            relative_path: catalog.join(PRODUCER_METRICS_MODULE_FILE),
            text: render_producer_metrics_module(),
        },
        GeneratedFile {
            relative_path: PathBuf::from(CORE_STUB_FILE),
            text: render_core_stub(),
        },
    ]
}

/// Write every file under `package_dir`, and remove stale generated files in `_catalog/`.
pub fn write_all(package_dir: &Path, files: &[GeneratedFile]) -> Result<WriteReport, CodegenError> {
    let catalog_folder = package_dir.join(CATALOG_FOLDER);
    std::fs::create_dir_all(&catalog_folder).map_err(|cause| CodegenError::Io {
        path: catalog_folder.clone(),
        operation: FileOperation::CreateFolder,
        cause,
    })?;
    for file in files {
        let path = package_dir.join(&file.relative_path);
        std::fs::write(&path, &file.text).map_err(|cause| CodegenError::Io {
            path: path.clone(),
            operation: FileOperation::Write,
            cause,
        })?;
    }
    let extra = extra_generated_files(package_dir, files)?;
    for path in &extra {
        std::fs::remove_file(path).map_err(|cause| CodegenError::Io {
            path: path.clone(),
            operation: FileOperation::Remove,
            cause,
        })?;
    }
    Ok(WriteReport {
        written: files.len(),
        removed: extra,
    })
}

/// Compare every file under `package_dir` with its generated text.
pub fn check_all(package_dir: &Path, files: &[GeneratedFile]) -> Result<CheckReport, CodegenError> {
    let mut differing = Vec::new();
    let mut missing = Vec::new();
    for file in files {
        let path = package_dir.join(&file.relative_path);
        match std::fs::read_to_string(&path) {
            Ok(text) if text == file.text => {}
            Ok(_other) => differing.push(path),
            Err(cause) if cause.kind() == ErrorKind::NotFound => missing.push(path),
            Err(cause) => {
                return Err(CodegenError::Io {
                    path,
                    operation: FileOperation::Read,
                    cause,
                })
            }
        }
    }
    let extra = extra_generated_files(package_dir, files)?;
    match (differing.is_empty(), missing.is_empty(), extra.is_empty()) {
        (true, true, true) => Ok(CheckReport::Current),
        _ => Ok(CheckReport::Stale {
            differing,
            missing,
            extra,
        }),
    }
}

fn extra_generated_files(
    package_dir: &Path,
    files: &[GeneratedFile],
) -> Result<Vec<PathBuf>, CodegenError> {
    let catalog_folder = package_dir.join(CATALOG_FOLDER);
    let entries = match std::fs::read_dir(&catalog_folder) {
        Ok(entries) => entries,
        Err(cause) if cause.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(cause) => {
            return Err(CodegenError::Io {
                path: catalog_folder,
                operation: FileOperation::ListFolder,
                cause,
            })
        }
    };
    let generated: Vec<PathBuf> = files
        .iter()
        .map(|file| package_dir.join(&file.relative_path))
        .collect();
    let mut extra = Vec::new();
    for (position, entry) in entries.enumerate() {
        if position >= MAX_CATALOG_FOLDER_ENTRIES {
            return Err(CodegenError::TooManyEntries {
                folder: catalog_folder,
                bound: MAX_CATALOG_FOLDER_ENTRIES,
            });
        }
        let path = entry
            .map_err(|cause| CodegenError::Io {
                path: catalog_folder.clone(),
                operation: FileOperation::ListFolder,
                cause,
            })?
            .path();
        let is_python = path.extension().is_some_and(|ext| ext == "py");
        if !is_python || generated.contains(&path) {
            continue;
        }
        let text = std::fs::read_to_string(&path).map_err(|cause| CodegenError::Io {
            path: path.clone(),
            operation: FileOperation::Read,
            cause,
        })?;
        if text.lines().next() == Some(GENERATED_HEADER) {
            extra.push(path);
        }
    }
    extra.sort();
    Ok(extra)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_folder(test: &str) -> PathBuf {
        let folder =
            std::env::temp_dir().join(format!("perennial-codegen-{test}-{}", std::process::id()));
        let _ignored = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).expect("scratch folder is created");
        folder
    }

    #[test]
    fn every_generated_file_has_unique_path_and_generated_header() {
        let files = render_all();
        assert_eq!(files.len(), 11);
        let paths: std::collections::BTreeSet<&PathBuf> =
            files.iter().map(|file| &file.relative_path).collect();
        assert_eq!(paths.len(), files.len());
        for file in &files {
            assert!(file.text.starts_with(GENERATED_HEADER));
        }
    }

    #[test]
    fn written_package_checks_as_current_and_detects_staleness() {
        let folder = scratch_folder("roundtrip");
        let files = render_all();
        let written = write_all(&folder, &files).expect("files write");
        assert_eq!(written.written, files.len());
        assert_eq!(
            check_all(&folder, &files).expect("check reads"),
            CheckReport::Current
        );
        let changed = folder.join(&files[1].relative_path);
        std::fs::write(&changed, "edited").expect("edit file");
        let report = check_all(&folder, &files).expect("check reads");
        assert!(matches!(report, CheckReport::Stale { .. }));
    }
}
