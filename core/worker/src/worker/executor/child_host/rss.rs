//! The resident set size of the child, sent with each end so the parent can
//! recycle a child at its memory limit. An unreadable size never recycles.
//!
//! An isolated child reads its size after every run, before it gives the end of
//! the run to the parent, so the read is on the way of its next run. On Linux it
//! reads the one file that holds the number (`/proc/self/statm`). The crate
//! `sysinfo` takes the number from the same file, but reads files of the whole
//! machine before it. Other systems have no such file and use `sysinfo`.

use perennial_core_model::core::reported_work::{RssMb, RssReading};

const BYTES_PER_MIB: f64 = 1024.0 * 1024.0;

#[cfg(target_os = "linux")]
pub(super) use linux::read_rss;
#[cfg(not(target_os = "linux"))]
pub(super) use other_systems::read_rss;

/// The reading of `bytes` resident bytes. Pure.
fn reading_of_bytes(bytes: u64) -> RssReading {
    match RssMb::new(bytes as f64 / BYTES_PER_MIB) {
        Some(rss) => RssReading::Mb(rss),
        None => RssReading::Unreadable,
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::reading_of_bytes;
    use perennial_core_model::core::reported_work::RssReading;

    /// The memory use of the reading process, counted in pages (`proc_pid_statm(5)`):
    /// seven numbers on one line, the second one is the resident set size.
    pub(super) const STATM: &str = "/proc/self/statm";

    /// The resident set size of this process. Unreadable when the file or the page
    /// size cannot be read.
    pub(crate) fn read_rss() -> RssReading {
        // SAFETY: `sysconf` reads one constant of the system and takes no pointer.
        let page_bytes = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        match (std::fs::read_to_string(STATM), u64::try_from(page_bytes)) {
            (Ok(statm), Ok(page_bytes)) => reading_of_statm(&statm, page_bytes),
            (Err(_), _) | (_, Err(_)) => RssReading::Unreadable,
        }
    }

    /// The reading of the text `statm` of [`STATM`] with pages of `page_bytes`.
    /// Unreadable when the second number is missing, is no number, or its bytes
    /// pass the largest `u64`. Pure.
    pub(super) fn reading_of_statm(statm: &str, page_bytes: u64) -> RssReading {
        let resident_bytes = statm
            .split_ascii_whitespace()
            .nth(1)
            .and_then(|pages| pages.parse::<u64>().ok())
            .and_then(|pages| pages.checked_mul(page_bytes));
        match resident_bytes {
            Some(bytes) => reading_of_bytes(bytes),
            None => RssReading::Unreadable,
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod other_systems {
    use super::reading_of_bytes;
    use perennial_core_model::core::reported_work::RssReading;

    /// The resident set size of this process. Unreadable when the system refuses it.
    pub(crate) fn read_rss() -> RssReading {
        super::sysinfo_bytes().map_or(RssReading::Unreadable, reading_of_bytes)
    }
}

/// The resident bytes of this process as `sysinfo` reads them; `None` when it
/// cannot.
#[cfg(any(test, not(target_os = "linux")))]
fn sysinfo_bytes() -> Option<u64> {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};

    let pid = sysinfo::get_current_pid().ok()?;
    let mut system = System::new().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_memory(),
    );
    system.process(pid).map(sysinfo::Process::memory)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reading is the size of this process: between half and twice the size
    /// that `sysinfo` reads after it. Other tests of the process run beside this
    /// one and move the size between the two reads, but a wrong field or a wrong
    /// page size differs by more than that.
    #[test]
    fn the_reading_is_the_resident_size_of_this_process() {
        let RssReading::Mb(read) = read_rss() else {
            panic!("this process can read its own size");
        };
        let expected = sysinfo_bytes().expect("sysinfo reads this process") as f64;
        assert!(
            read.bytes() > expected / 2.0 && read.bytes() < expected * 2.0,
            "read {} bytes, sysinfo {expected}",
            read.bytes()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_second_number_of_statm_counts_the_resident_pages() {
        let read = linux::reading_of_statm("9000 512 300 10 0 800 0\n", 4096);
        assert_eq!(
            read,
            RssReading::Mb(RssMb::new(2.0).expect("2 MiB is a size"))
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_text_with_no_resident_pages_is_unreadable() {
        for text in [
            "",
            "9000",
            "9000 many 300",
            "9000 -1 300",
            "9000 18446744073709551615",
        ] {
            assert_eq!(
                linux::reading_of_statm(text, 4096),
                RssReading::Unreadable,
                "{text:?}"
            );
        }
    }
}
