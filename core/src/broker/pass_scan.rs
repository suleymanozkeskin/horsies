//! How a background pass reads past rows that it cannot settle. A pass reads the oldest
//! rows first and at most a batch of them. A row whose partition is missing stays where
//! it is, so a pass that always starts at the oldest row can meet such rows alone.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

/// Where a scan in the order (time, run id) starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanStart {
    /// At the oldest row.
    Oldest,
    /// Behind the row of `run` with the time `at`.
    Behind { at: DateTime<Utc>, run: Uuid },
}

impl ScanStart {
    /// The two values that a scan statement binds; it reads two NULLs as the oldest row.
    /// Pure.
    pub(crate) const fn bound(self) -> (Option<DateTime<Utc>>, Option<Uuid>) {
        match self {
            Self::Oldest => (None, None),
            Self::Behind { at, run } => (Some(at), Some(run)),
        }
    }
}

/// Whether a pass scans again behind its last row: the scan gave a full batch, so there
/// can be more rows, and `staying` of them stay in the scan of the next pass. When no
/// row stays, the next pass reads the rest from its start. Pure.
pub(crate) const fn reads_on(scanned: usize, batch_size: usize, staying: usize) -> bool {
    scanned >= batch_size && staying > 0
}

/// Whether partition maintenance makes a missing partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartitionOutlook {
    /// Its window is one that maintenance covers.
    MadeByMaintenance,
    /// Its window is one that maintenance does not cover.
    NotMadeByMaintenance,
    /// The pass did not read the window.
    NotRead,
}

impl PartitionOutlook {
    const fn text(self) -> &'static str {
        match self {
            Self::MadeByMaintenance => "partition maintenance makes it",
            Self::NotMadeByMaintenance => "partition maintenance does not make it",
            Self::NotRead => "the pass did not read whether partition maintenance makes it",
        }
    }
}

/// One missing partition of a pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MissingPartition {
    runs: usize,
    first_run: Uuid,
    outlook: PartitionOutlook,
}

/// The missing partitions that one pass met, by name, each with the runs that need it.
#[derive(Debug, Default)]
pub(crate) struct MissingPartitions {
    by_name: BTreeMap<String, MissingPartition>,
}

impl MissingPartitions {
    /// Counts `run`, which the pass could not settle without the partition `leaf_name`.
    pub(crate) fn count(&mut self, leaf_name: String, run: Uuid, outlook: PartitionOutlook) {
        self.by_name
            .entry(leaf_name)
            .and_modify(|missing| missing.runs += 1)
            .or_insert(MissingPartition {
                runs: 1,
                first_run: run,
                outlook,
            });
    }

    /// Writes one warning for each missing partition of `pass`.
    pub(crate) fn log(&self, pass: &'static str) {
        for (leaf_name, missing) in &self.by_name {
            let MissingPartition {
                runs,
                first_run,
                outlook,
            } = missing;
            let outlook = outlook.text();
            tracing::warn!(
                pass,
                partition = leaf_name.as_str(),
                runs,
                first_run = %first_run,
                "the partition perennial.{leaf_name} is missing, and {runs} run(s) of the {pass} \
                 need it; {outlook}; each of them waits, and a pass settles it after the \
                 partition is there"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::LogCapture;

    #[test]
    fn a_pass_reads_on_only_behind_a_full_batch_with_a_row_that_stays() {
        assert!(reads_on(2, 2, 1));
        assert!(!reads_on(2, 2, 0));
        assert!(!reads_on(1, 2, 1));
    }

    #[test]
    fn each_missing_partition_is_one_warning_with_its_count_and_first_run() {
        let runs = [1, 2, 3].map(Uuid::from_u128);
        let mut missing = MissingPartitions::default();
        missing.count("ends_a".to_owned(), runs[0], PartitionOutlook::NotRead);
        missing.count("ends_a".to_owned(), runs[1], PartitionOutlook::NotRead);
        missing.count(
            "ends_b".to_owned(),
            runs[2],
            PartitionOutlook::MadeByMaintenance,
        );
        let capture = LogCapture::new();
        let guard = capture.set_default();

        missing.log("test pass");

        drop(guard);
        let lines = capture.lines_starting(tracing::Level::WARN, "the partition perennial.ends_");
        let facts: Vec<_> = lines
            .iter()
            .map(|line| {
                (
                    line.field("partition"),
                    line.field("runs"),
                    line.field("first_run"),
                )
            })
            .collect();
        let first = [runs[0].to_string(), runs[2].to_string()];
        assert_eq!(
            facts,
            vec![
                (Some("ends_a"), Some("2"), Some(first[0].as_str())),
                (Some("ends_b"), Some("1"), Some(first[1].as_str())),
            ]
        );
    }
}
