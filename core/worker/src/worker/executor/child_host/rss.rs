//! The resident set size of the child, sent with each end so the parent can
//! recycle a child at its memory limit. An unreadable size never recycles.
//!
//! A child reads its size after every run, before it gives the end of the run to
//! the parent, so the read is on the way of its next run. On Linux it reads the one
//! file that holds the number (`/proc/self/statm`), and keeps it open: each read at
//! the start of the file gives the size of that moment. The crate `sysinfo` takes
//! the number from the same file, but reads files of the whole machine before it.
//! Other systems have no such file and use `sysinfo`.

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
    use std::fs::File;
    use std::os::unix::fs::FileExt;
    use std::sync::OnceLock;

    use super::reading_of_bytes;
    use perennial_core_model::core::reported_work::RssReading;

    /// The memory use of the reading process, counted in pages (`proc_pid_statm(5)`):
    /// seven numbers on one line, the second one is the resident set size.
    pub(super) const STATM: &str = "/proc/self/statm";

    /// The first two numbers of [`STATM`] and the space after each: a number has at
    /// most the 20 digits of the largest `u64`.
    const FIRST_NUMBERS_BYTES: usize = 2 * (20 + 1);

    /// [`STATM`], opened by the process `pid`. The file shows the memory of that
    /// process, also to a process that is forked from it later.
    pub(super) struct OpenStatm {
        pub(super) pid: u32,
        pub(super) file: File,
    }

    impl OpenStatm {
        pub(super) fn of_this_process() -> std::io::Result<Self> {
            Ok(Self {
                pid: std::process::id(),
                file: File::open(STATM)?,
            })
        }

        /// The size of this process now. Unreadable when the file cannot be read.
        pub(super) fn reading(&self, page_bytes: u64) -> RssReading {
            let mut start = [0_u8; FIRST_NUMBERS_BYTES];
            match self.file.read_at(&mut start, 0) {
                Ok(read) => match std::str::from_utf8(&start[..read]) {
                    Ok(statm) => reading_of_statm(statm, page_bytes),
                    Err(_not_text) => RssReading::Unreadable,
                },
                Err(_) => RssReading::Unreadable,
            }
        }
    }

    /// The opens of [`STATM`] that [`read_rss`] made in this process, for a test
    /// that counts them.
    #[cfg(any(test, feature = "test-support"))]
    pub(super) static READING_OPENS: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    /// [`OpenStatm::of_this_process`], counted for the tests.
    fn open_for_reading() -> std::io::Result<OpenStatm> {
        #[cfg(any(test, feature = "test-support"))]
        READING_OPENS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        OpenStatm::of_this_process()
    }

    /// The resident set size of this process. Unreadable when the file or the page
    /// size cannot be read. The first reading of a process opens [`STATM`]; a later
    /// one reads the open file again.
    pub(crate) fn read_rss() -> RssReading {
        static OPENED: OnceLock<std::io::Result<OpenStatm>> = OnceLock::new();
        // SAFETY: `sysconf` reads one constant of the system and takes no pointer.
        let page_bytes = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let Ok(page_bytes) = u64::try_from(page_bytes) else {
            return RssReading::Unreadable;
        };
        match OPENED.get_or_init(open_for_reading) {
            Ok(statm) if statm.pid == std::process::id() => statm.reading(page_bytes),
            // This process was forked after the open, or the first open failed.
            Ok(_) | Err(_) => match open_for_reading() {
                Ok(statm) => statm.reading(page_bytes),
                Err(_) => RssReading::Unreadable,
            },
        }
    }

    /// The reading of the text `statm` of [`STATM`], or of its start, with pages of
    /// `page_bytes`. The kernel writes the numbers with one space between two of
    /// them, so the second number is whole only when the space after it is in the
    /// text: a read that ends before that space is a short read. Unreadable for a
    /// short read, and when the second number is missing, is no number, or its
    /// bytes pass the largest `u64`. Pure.
    pub(super) fn reading_of_statm(statm: &str, page_bytes: u64) -> RssReading {
        let mut numbers = statm.split(' ');
        let resident_bytes = match (numbers.next(), numbers.next(), numbers.next()) {
            (Some(_size), Some(pages), Some(_after_the_space)) => pages
                .parse::<u64>()
                .ok()
                .and_then(|pages| pages.checked_mul(page_bytes)),
            _ => None,
        };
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

    /// The variable that makes [`growth_probe`] run its body.
    #[cfg(target_os = "linux")]
    const GROWTH_PROBE_ENV: &str = "PERENNIAL_TEST_RSS_GROWTH_PROBE";
    /// The full name of that probe, for `--exact`.
    #[cfg(target_os = "linux")]
    const GROWTH_PROBE_TEST: &str = "worker::executor::child_host::rss::tests::growth_probe";
    /// The exit code of a probe whose later reading showed the growth. Not 0: a
    /// probe that does not run its body ends with 0.
    #[cfg(target_os = "linux")]
    const GROWTH_SHOWN: i32 = 40;
    /// The exit code of a probe whose later reading did not show the growth.
    #[cfg(target_os = "linux")]
    const GROWTH_NOT_SHOWN: i32 = 41;

    /// The body of the probe process, the only test that runs in it: a reading,
    /// 64 MiB more of written memory, and a reading of the open file again. No
    /// other test moves the size between the two. Without [`GROWTH_PROBE_ENV`] it
    /// returns at once.
    #[cfg(target_os = "linux")]
    #[test]
    fn growth_probe() {
        if std::env::var_os(GROWTH_PROBE_ENV).is_none() {
            return;
        }
        const GROWTH_BYTES: usize = 64 << 20;
        let size = || match read_rss() {
            RssReading::Mb(rss) => rss.bytes(),
            RssReading::Unreadable => panic!("this process can read its own size"),
        };
        let before = size();
        // Each page is written, so it is resident.
        let grown = vec![1_u8; GROWTH_BYTES];
        let after = size();
        let shown = after - before > GROWTH_BYTES as f64 / 2.0 && grown.len() == GROWTH_BYTES;
        std::process::exit(match shown {
            true => GROWTH_SHOWN,
            false => GROWTH_NOT_SHOWN,
        });
    }

    /// A reading of the open file gives the size of that moment, not the size of
    /// its open: the probe grows by 64 MiB between two readings.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_later_reading_shows_the_growth_of_the_process() {
        let status = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args([
                "--exact",
                GROWTH_PROBE_TEST,
                "--nocapture",
                "--test-threads=1",
            ])
            .env(GROWTH_PROBE_ENV, "1")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .expect("the probe process runs");
        assert_eq!(status.code(), Some(GROWTH_SHOWN), "{status}");
    }

    /// After the first reading of a process, a reading opens no file and
    /// allocates nothing: the cost of a job is one read of the open file.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_reading_after_the_first_opens_no_file_and_allocates_nothing() {
        use perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread;
        use std::sync::atomic::Ordering;

        const READINGS: usize = 100;
        assert!(matches!(read_rss(), RssReading::Mb(_)), "the first reading");
        let opens = linux::READING_OPENS.load(Ordering::Relaxed);
        let allocations = alloc_count_of_this_thread();
        for _ in 0..READINGS {
            assert!(matches!(read_rss(), RssReading::Mb(_)));
        }

        assert_eq!(alloc_count_of_this_thread(), allocations);
        assert_eq!(linux::READING_OPENS.load(Ordering::Relaxed), opens);
    }

    /// The file of another process says nothing of this one, so a forked process
    /// needs an open of its own.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_open_file_names_the_process_that_opened_it() {
        let statm = linux::OpenStatm::of_this_process().expect("the file opens");
        assert_eq!(statm.pid, std::process::id());
        let RssReading::Mb(read) = statm.reading(4096) else {
            panic!("this process can read its own size");
        };
        assert!(read.bytes() > 0.0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_second_number_of_statm_counts_the_resident_pages() {
        let two_mib = RssReading::Mb(RssMb::new(2.0).expect("2 MiB is a size"));
        // The whole text, and the start of it that holds the space after the
        // second number.
        for text in ["9000 512 300 10 0 800 0\n", "9000 512 "] {
            assert_eq!(linux::reading_of_statm(text, 4096), two_mib, "{text:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_text_with_no_resident_pages_is_unreadable() {
        for text in [
            "",
            "9000",
            "9000 many 300",
            "9000 -1 300",
            "9000 18446744073709551615 0",
            // A short read: it ends before the space after the second number,
            // which can be cut.
            "9000 51",
            "9000 512",
        ] {
            assert_eq!(
                linux::reading_of_statm(text, 4096),
                RssReading::Unreadable,
                "{text:?}"
            );
        }
    }
}
