//! The frame link of a host that reads the parent's frames itself: the
//! intake of each frame before and after the init frame, the record of the
//! lease at the receipt, the items that end the link, and the count of the
//! runs held. The exit of the watch is checked in a probe process
//! (`run_lease_tests`, case `host-link`).

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use super::host_link::{
    start_host_frame_link, HostFrameLink, HostLinkEnd, HostLinkItem, NoItemWithin, NoRunHeld,
    HANDLER_LINK_FRAME_BOUND, HOST_LINK_FRAME_BOUND,
};
use super::run_lease::LeaseState;
use crate::worker::executor::protocol::{
    encode_parent_frame, ParentFrame, ParentFrameRefusal, RunLease, RunLeaseMicros,
    MAX_EVENTS_PER_FRAME, MAX_EVENT_WIRE_BYTES, PROTOCOL_VERSION,
};
use perennial_core_model::core::child_start::MAX_SEATS_PER_SHARED_ASYNC_CHILD;

/// The init frame of a Python child of the kind `kind`, as the worker
/// writes its metadata.
pub(super) fn init_bytes(kind: &str) -> Vec<u8> {
    let meta = format!(
        concat!(
            r#"{{"kind":"init","protocol":{protocol},"program":{{"kind":"host"}},"log_level":"info","#,
            r#""database":null,"#,
            r#""process_name":"perennial-child","child_kind":{kind},"#,
            r#""start_hook":{{"kind":"no_start_hook"}},"stored_value_limit_bytes":1048576,"#,
            r#""sends_and_starts":"allowed","#,
            r#""notice_forwarding":"not_forwarded","ended_spans":{{"kind":"no_spans"}},"served_app":{{"kind":"no_client"}}}}"#,
        ),
        protocol = PROTOCOL_VERSION,
        kind = kind,
    );
    framed(meta.as_bytes())
}

pub(super) const ISOLATED_KIND: &str =
    r#"{"kind":"isolated","pool":{"min_size":0,"max_size":1,"check":true}}"#;
const HANDLER_KIND: &str = r#"{"kind":"handler"}"#;

/// A frame with metadata `meta` and no body.
fn framed(meta: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u32::try_from(meta.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(&0_u64.to_be_bytes());
    bytes.extend_from_slice(meta);
    bytes
}

fn lease_micros(micros: u64) -> RunLease {
    RunLease::Until {
        remaining_micros: RunLeaseMicros::new(micros).unwrap(),
    }
}

fn write_frame(mut parent: &UnixStream, frame: &ParentFrame) {
    parent
        .write_all(&encode_parent_frame(frame).unwrap().to_bytes())
        .expect("the parent side writes");
}

fn write_bytes(mut parent: &UnixStream, bytes: &[u8]) {
    parent.write_all(bytes).expect("the parent side writes");
}

/// A link on one end of a socket pair, and the parent's end.
fn link_pair() -> (HostFrameLink, UnixStream) {
    let (ours, parent) = UnixStream::pair().unwrap();
    (
        start_host_frame_link(ours).expect("the link starts"),
        parent,
    )
}

/// The next item must be a frame; it is returned.
fn next_frame(link: &HostFrameLink) -> ParentFrame {
    match link.next_item() {
        HostLinkItem::Frame(frame) => *frame,
        other => panic!("expected a frame, got {other:?}"),
    }
}

/// A task child: the link records the lease of a run frame at its receipt
/// and hands the run on; it records a `run_lease` frame and does not hand
/// it on, so the next frame the host gets is the one after it.
#[test]
fn a_task_child_gets_its_runs_and_the_link_keeps_its_renewals() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &init_bytes(ISOLATED_KIND));
    assert!(matches!(next_frame(&link), ParentFrame::Init(_)));
    assert_eq!(link.lease_state(), LeaseState::NoneReceived);

    let before = Instant::now();
    write_frame(&parent, &ParentFrame::RunLease(lease_micros(60_000_000)));
    write_frame(&parent, &ParentFrame::Stop);
    assert_eq!(next_frame(&link), ParentFrame::Stop);
    match link.lease_state() {
        LeaseState::EndsAt(end) => {
            assert!(end >= before + Duration::from_millis(60_000));
            assert!(end <= Instant::now() + Duration::from_millis(60_000));
        }
        other => panic!("the renewal was not recorded: {other:?}"),
    }
    write_frame(&parent, &ParentFrame::RunLease(RunLease::NotEnforced));
    write_frame(&parent, &ParentFrame::Stop);
    assert_eq!(next_frame(&link), ParentFrame::Stop);
    assert_eq!(link.lease_state(), LeaseState::NotEnforced);
}

/// The handler child holds no run: the link hands its lease frame on, and
/// records nothing.
#[test]
fn the_handler_child_gets_a_lease_frame() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &init_bytes(HANDLER_KIND));
    assert!(matches!(next_frame(&link), ParentFrame::Init(_)));
    write_frame(&parent, &ParentFrame::RunLease(lease_micros(5_000)));
    assert_eq!(
        next_frame(&link),
        ParentFrame::RunLease(lease_micros(5_000))
    );
    assert_eq!(link.lease_state(), LeaseState::NoneReceived);
}

/// Before the init frame the link hands every frame on.
#[test]
fn before_the_init_frame_every_frame_is_handed_on() {
    let (link, parent) = link_pair();
    write_frame(&parent, &ParentFrame::RunLease(lease_micros(5_000)));
    assert_eq!(
        next_frame(&link),
        ParentFrame::RunLease(lease_micros(5_000))
    );
    assert_eq!(link.lease_state(), LeaseState::NoneReceived);
}

/// The end of the socket ends the link: `Eof`, then `AfterEnd`.
#[test]
fn the_end_of_the_socket_ends_the_link() {
    let (link, parent) = link_pair();
    drop(parent);
    assert!(matches!(
        link.next_item(),
        HostLinkItem::Ended(HostLinkEnd::Eof)
    ));
    assert!(matches!(
        link.next_item(),
        HostLinkItem::Ended(HostLinkEnd::AfterEnd)
    ));
}

/// A frame that does not decode is handed on as refused, and the link
/// reads no more.
#[test]
fn a_bad_frame_is_refused_and_ends_the_link() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &framed(br#"{"kind":"no_such_frame"}"#));
    assert!(matches!(
        link.next_item(),
        HostLinkItem::Refused(ParentFrameRefusal::Malformed(_))
    ));
    assert!(matches!(
        link.next_item(),
        HostLinkItem::Ended(HostLinkEnd::AfterEnd)
    ));
}

/// The runs held count from `begin_run` to `end_run`; an `end_run` with no
/// run held is refused and leaves the count at zero.
#[test]
fn the_runs_held_count_from_begin_to_end() {
    let (link, _parent) = link_pair();
    link.begin_run();
    link.begin_run();
    assert_eq!(link.runs_held(), 2);
    assert_eq!(link.end_run(), Ok(()));
    assert_eq!(link.end_run(), Ok(()));
    assert_eq!(link.runs_held(), 0);
    assert_eq!(link.end_run(), Err(NoRunHeld));
    assert_eq!(link.runs_held(), 0);
}

/// The host may set the shared socket non-blocking (a Python socket
/// timeout): the link waits for the bytes and reads the frame.
#[test]
fn a_socket_that_the_host_set_non_blocking_is_read_on() {
    let (ours, parent) = UnixStream::pair().unwrap();
    ours.set_nonblocking(true).unwrap();
    let link = start_host_frame_link(ours).expect("the link starts");
    std::thread::sleep(NOT_YET_PAUSE);
    write_frame(&parent, &ParentFrame::Stop);
    assert_eq!(next_frame(&link), ParentFrame::Stop);
}

/// A bounded take with no frame in time says so; the frame that comes
/// later is the next item.
#[test]
fn a_bounded_take_with_no_frame_in_time_says_so() {
    let (link, parent) = link_pair();
    assert_eq!(
        link.next_item_within(NOT_YET_PAUSE).err(),
        Some(NoItemWithin(NOT_YET_PAUSE)),
    );
    write_frame(&parent, &ParentFrame::Stop);
    match link.next_item_within(Duration::from_secs(10)) {
        Ok(HostLinkItem::Frame(frame)) => assert_eq!(*frame, ParentFrame::Stop),
        other => panic!("expected the stop frame, got {other:?}"),
    }
}

/// A wait for a frame that must not come yet.
const NOT_YET_PAUSE: Duration = Duration::from_millis(200);

/// The most stop frames that a flood writes: far past the protocol bound.
const FLOOD_FRAMES: usize = 2 * HOST_LINK_FRAME_BOUND;
/// The wait for the link to read what the socket holds.
const SETTLE_PAUSE: Duration = Duration::from_millis(300);
/// The polls of a wait for the link to queue frames, and the time between
/// two: about 10 s.
const QUEUE_POLLS: u32 = 400;
const QUEUE_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Write stop frames to `parent`, made non-blocking, one write each, until
/// the socket refuses one or [`FLOOD_FRAMES`] went out; the frames written
/// whole.
fn flood_stop_frames(parent: &UnixStream) -> usize {
    parent.set_nonblocking(true).unwrap();
    let stop = encode_parent_frame(&ParentFrame::Stop).unwrap().to_bytes();
    let mut stream = parent;
    let mut whole = 0;
    for _ in 0..FLOOD_FRAMES {
        match stream.write(&stop) {
            Ok(written) if written == stop.len() => whole += 1,
            Ok(_part) => break,
            Err(error) => match error.kind() {
                std::io::ErrorKind::WouldBlock => break,
                other => panic!("a write of the parent side failed: {other:?}"),
            },
        }
    }
    whole
}

/// Wait until `link` holds `frames` frames for the host.
fn until_queued(link: &HostFrameLink, frames: usize) {
    for _ in 0..QUEUE_POLLS {
        if link.queued_items() == frames {
            return;
        }
        std::thread::sleep(QUEUE_POLL_INTERVAL);
    }
    panic!(
        "the link holds {} frames, not {frames}",
        link.queued_items()
    );
}

/// The handler child records no lease, so its link needs no read-ahead: a
/// host that takes no frame finds the link at its small bound, and the
/// socket holds the parent back.
#[test]
fn the_link_of_the_handler_child_stops_reading_at_its_bound() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &init_bytes(HANDLER_KIND));
    assert!(matches!(next_frame(&link), ParentFrame::Init(_)));

    let written = flood_stop_frames(&parent);
    std::thread::sleep(SETTLE_PAUSE);
    assert!(
        written < FLOOD_FRAMES,
        "the socket never held the parent back"
    );
    assert_eq!(link.queued_items(), HANDLER_LINK_FRAME_BOUND);
    assert_eq!(next_frame(&link), ParentFrame::Stop);
    until_queued(&link, HANDLER_LINK_FRAME_BOUND);
}

/// A task child keeps reading: the frames that a parent sends ahead under
/// the protocol all wait in the link, so the renewals behind them are read.
#[test]
fn the_link_of_a_task_child_reads_ahead_the_frames_of_the_protocol() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &init_bytes(ISOLATED_KIND));
    assert!(matches!(next_frame(&link), ParentFrame::Init(_)));
    let ahead = 2 * MAX_SEATS_PER_SHARED_ASYNC_CHILD as usize + 1;
    for _ in 0..ahead {
        write_frame(&parent, &ParentFrame::Stop);
    }
    until_queued(&link, ahead);
}

/// The bytes that the link of the handler child holds in frames: the queued
/// frames and the one the link thread holds while it waits, at most 34 MiB
/// of events (two frames of 256 events of at most 66 KiB).
#[test]
fn the_handler_link_holds_at_most_thirty_four_mebibytes_of_events() {
    let held_event_bytes =
        (HANDLER_LINK_FRAME_BOUND + 1) * MAX_EVENTS_PER_FRAME * MAX_EVENT_WIRE_BYTES;
    assert!(held_event_bytes <= 34 << 20, "{held_event_bytes} bytes");
}
