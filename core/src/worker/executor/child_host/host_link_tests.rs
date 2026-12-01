//! The frame link of a host that reads the parent's frames itself: the
//! intake of each frame before and after the init frame, the record of the
//! lease at the receipt, the items that end the link, and the count of the
//! runs held. The exit of the watch is checked in a probe process
//! (`claim_lease_tests`, case `host-link`).

use std::io::Write;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use super::claim_lease::LeaseState;
use super::host_link::{
    start_host_frame_link, HostFrameLink, HostLinkEnd, HostLinkItem, NoItemWithin, NoRunHeld,
};
use crate::worker::executor::protocol::{
    encode_parent_frame, ClaimLease, ClaimLeaseMs, ParentFrame, ParentFrameRefusal,
};

/// The init frame of a Python child of the kind `kind`, as the worker
/// writes its metadata.
pub(super) fn init_bytes(kind: &str) -> Vec<u8> {
    let meta = format!(
        concat!(
            r#"{{"kind":"init","protocol":6,"program":{{"kind":"host"}},"log_level":"info","#,
            r#""database_url":"postgresql://u@h/db","#,
            r#""connection":{{"tcp_keepalives":{{"kind":"off"}},"#,
            r#""tcp_user_timeout":{{"kind":"system_default"}},"#,
            r#""server_sessions":{{"kind":"kept"}}}},"#,
            r#""process_name":"horsies-child","child_kind":{kind}}}"#,
        ),
        kind = kind,
    );
    framed(meta.as_bytes())
}

pub(super) const ISOLATED_KIND: &str =
    r#"{"kind":"isolated","pool":{"min_size":0,"max_size":1,"check":true},"task_send_pool":1}"#;
const HANDLER_KIND: &str = r#"{"kind":"handler","task_send_pool":1}"#;

/// A frame with metadata `meta` and no body.
fn framed(meta: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&u32::try_from(meta.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(&0_u64.to_be_bytes());
    bytes.extend_from_slice(meta);
    bytes
}

fn lease_ms(milliseconds: u64) -> ClaimLease {
    ClaimLease::Until {
        remaining_ms: ClaimLeaseMs::new(milliseconds).unwrap(),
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
/// and hands the run on; it records a `claim_lease` frame and does not hand
/// it on, so the next frame the host gets is the one after it.
#[test]
fn a_task_child_gets_its_runs_and_the_link_keeps_its_renewals() {
    let (link, parent) = link_pair();
    write_bytes(&parent, &init_bytes(ISOLATED_KIND));
    assert!(matches!(next_frame(&link), ParentFrame::Init(_)));
    assert_eq!(link.lease_state(), LeaseState::NoneReceived);

    let before = Instant::now();
    write_frame(&parent, &ParentFrame::ClaimLease(lease_ms(60_000)));
    write_frame(&parent, &ParentFrame::Stop);
    assert_eq!(next_frame(&link), ParentFrame::Stop);
    match link.lease_state() {
        LeaseState::EndsAt(end) => {
            assert!(end >= before + Duration::from_millis(60_000));
            assert!(end <= Instant::now() + Duration::from_millis(60_000));
        }
        other => panic!("the renewal was not recorded: {other:?}"),
    }
    write_frame(&parent, &ParentFrame::ClaimLease(ClaimLease::NotEnforced));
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
    write_frame(&parent, &ParentFrame::ClaimLease(lease_ms(5)));
    assert_eq!(next_frame(&link), ParentFrame::ClaimLease(lease_ms(5)));
    assert_eq!(link.lease_state(), LeaseState::NoneReceived);
}

/// Before the init frame the link hands every frame on.
#[test]
fn before_the_init_frame_every_frame_is_handed_on() {
    let (link, parent) = link_pair();
    write_frame(&parent, &ParentFrame::ClaimLease(lease_ms(5)));
    assert_eq!(next_frame(&link), ParentFrame::ClaimLease(lease_ms(5)));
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
