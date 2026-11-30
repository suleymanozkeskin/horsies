//! Retained archive decoders by independent domain.

use super::versions::ArchiveDomain;

const RETAINED_HISTORY_ROW_VERSIONS: &[i16] = &[1];
const RETAINED_RESULT_VERSIONS: &[i16] = &[1];
const RETAINED_ATTEMPT_VERSIONS: &[i16] = &[1, 2];
const RETAINED_RERUN_INPUT_VERSIONS: &[i16] = &[1];

pub fn retained_versions(domain: ArchiveDomain) -> &'static [i16] {
    match domain {
        ArchiveDomain::HistoryRow => RETAINED_HISTORY_ROW_VERSIONS,
        ArchiveDomain::Result => RETAINED_RESULT_VERSIONS,
        ArchiveDomain::Attempts => RETAINED_ATTEMPT_VERSIONS,
        ArchiveDomain::RerunInput => RETAINED_RERUN_INPUT_VERSIONS,
    }
}

pub fn is_retained(domain: ArchiveDomain, version: i16) -> bool {
    retained_versions(domain).contains(&version)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The attempt archive retains versions 1 and 2; every other domain
    /// retains version 1 alone.
    #[test]
    fn each_archive_domain_retains_its_versions() {
        assert_eq!(ArchiveDomain::ALL.len(), 4);
        for domain in ArchiveDomain::ALL {
            let expected: &[i16] = match domain {
                ArchiveDomain::Attempts => &[1, 2],
                ArchiveDomain::HistoryRow | ArchiveDomain::Result | ArchiveDomain::RerunInput => {
                    &[1]
                }
            };
            assert_eq!(retained_versions(domain), expected);
            assert!(is_retained(domain, 1));
            assert_eq!(is_retained(domain, 2), expected.contains(&2));
            assert!(!is_retained(domain, 3));
        }
    }

    /// The committed `core/contract/stored_envelopes.txt` lists the stored
    /// envelope versions that this build reads: one line per archive domain
    /// and one for the rerun-input envelope, sorted by name. The contract
    /// check (`tools/contract-check`) reads the file.
    #[test]
    fn the_committed_stored_envelope_file_lists_the_retained_versions() {
        use crate::core::history::rerun::input_envelope::INPUT_ENVELOPE_VERSION;
        let line = |name: &str, versions: &[i16]| {
            let listed: Vec<String> = versions.iter().map(i16::to_string).collect();
            format!("stored_envelope {name} versions {}\n", listed.join(","))
        };
        let mut lines: Vec<String> = ArchiveDomain::ALL
            .into_iter()
            .map(|domain| {
                let name = match domain {
                    ArchiveDomain::HistoryRow => "history_row",
                    ArchiveDomain::Result => "result",
                    ArchiveDomain::Attempts => "attempts",
                    ArchiveDomain::RerunInput => "rerun_input",
                };
                line(name, retained_versions(domain))
            })
            .collect();
        lines.push(line("input_envelope", &[INPUT_ENVELOPE_VERSION]));
        lines.sort();
        assert_eq!(
            lines.concat(),
            include_str!("../../../../contract/stored_envelopes.txt")
        );
    }
}
