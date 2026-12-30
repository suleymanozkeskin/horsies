//! The crates that hold the code of the core, for the guards that read its source.
//!
//! `tests/fixtures/crates.toml` is the list. A top-level module belongs to one crate only, so a path from the source
//! folder (`db/pool.rs`) names one file of the core, whichever crate has it.

use std::fs;
use std::path::{Path, PathBuf};

use crate::production_sources::{production_sources, ProductionSource};

/// One crate of the core.
pub struct CoreCrate {
    /// The name of the package of the crate.
    pub package: String,
    /// The folder of the crate.
    pub root: PathBuf,
}

impl CoreCrate {
    /// The source folder of the crate.
    pub fn source(&self) -> PathBuf {
        self.root.join("src")
    }
}

/// The root of the repository.
pub fn repository() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("the core is a folder of the repository")
        .to_path_buf()
}

/// The crates of the core, in the order of the list.
///
/// Panics: a list that does not read or names no crate (the test cannot run).
pub fn core_crates() -> Vec<CoreCrate> {
    let list = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/crates.toml");
    let text = fs::read_to_string(&list)
        .unwrap_or_else(|error| panic!("read {}: {error}", list.display()));
    let document: toml::Table = text.parse().expect("the list of the crates is TOML");
    let repository = repository();
    let crates: Vec<CoreCrate> = document["crate"]
        .as_array()
        .expect("a list of crates")
        .iter()
        .map(|entry| CoreCrate {
            package: entry["package"]
                .as_str()
                .expect("the package of a crate")
                .to_owned(),
            root: repository.join(entry["folder"].as_str().expect("the folder of a crate")),
        })
        .collect();
    assert!(!crates.is_empty(), "the list names no crate");
    crates
}

/// The file or the folder at `relative`, a path from the source folder of its crate.
///
/// Panics: no crate has it, or more than one (the test cannot run).
pub fn place_in_the_core(relative: &str) -> PathBuf {
    let mut places: Vec<PathBuf> = core_crates()
        .iter()
        .map(|one| one.source().join(relative))
        .filter(|place| place.exists())
        .collect();
    assert_eq!(
        places.len(),
        1,
        "one crate of tests/fixtures/crates.toml has src/{relative}: {places:?}"
    );
    places.swap_remove(0)
}

/// Every production module file of every crate of the core.
pub fn production_sources_of_the_core() -> Vec<ProductionSource> {
    core_crates()
        .iter()
        .flat_map(|one| production_sources(&one.source()))
        .collect()
}
