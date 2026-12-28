//! The frame header and stream step parsers: no panic, bounded steps, and the
//! read-plan preconditions that the reader relies on.

use perennial_core::frame_protocol::{
    decode_parent_frame, next_step, parse_header, plan_read, FrameStep, DIRECT_BODY_BYTES,
    HEADER_BYTES, MAX_BODY_BYTES, MAX_META_BYTES, READ_BUFFER_BOUND,
};

use crate::{targets::Outcome, Target};

pub const TARGET: Target = Target {
    name: "frame_stream",
    check,
    tokens: &[],
};

fn check(data: &[u8]) -> Outcome {
    let over = parse_header_part(data);
    let step_tag = walk_steps(data);
    Outcome::Accepted(step_tag + u8::from(over))
}

fn parse_header_part(data: &[u8]) -> bool {
    let Some(header) = data.get(..HEADER_BYTES) else {
        return false;
    };
    let header: [u8; HEADER_BYTES] = header.try_into().expect("the slice has HEADER_BYTES");
    match parse_header(header) {
        Ok(sizes) => {
            if sizes.meta_bytes() < 2
                || sizes.meta_bytes() > MAX_META_BYTES as usize
                || sizes.body_bytes() > MAX_BODY_BYTES as usize
            {
                panic!(
                    "frame_stream: parse_header accepted meta={} body={} outside its bounds",
                    sizes.meta_bytes(),
                    sizes.body_bytes()
                );
            }
            false
        }
        Err(_) => true,
    }
}

fn walk_steps(buffer: &[u8]) -> u8 {
    let mut start = 0usize;
    let mut steps = 0usize;
    let limit = buffer.len() + 1;
    let mut tag = 0u8;
    while start < buffer.len() {
        if steps >= limit {
            panic!("frame_stream: next_step did not reach a stop after {limit} steps");
        }
        steps += 1;
        match next_step(buffer, start, buffer.len()) {
            FrameStep::WholeFrame {
                meta_at,
                body_at,
                frame_end,
            } => {
                check_whole(buffer, start, meta_at, body_at, frame_end);
                let _ = decode_parent_frame(
                    &buffer[meta_at..body_at],
                    buffer[body_at..frame_end].to_vec(),
                );
                start = frame_end;
                tag = 1;
            }
            FrameStep::NeedBytes { wanted } => {
                if wanted > READ_BUFFER_BOUND {
                    panic!("frame_stream: NeedBytes wanted={wanted} above READ_BUFFER_BOUND");
                }
                if wanted <= buffer.len() - start {
                    panic!(
                        "frame_stream: NeedBytes wanted={wanted} is not above the {} bytes at hand",
                        buffer.len() - start
                    );
                }
                let _ = plan_read(buffer.len(), start, buffer.len(), wanted);
                return tag.max(2);
            }
            FrameStep::ReadBodyDirectly {
                meta_at,
                body_at,
                body_bytes,
            } => {
                if meta_at != start + HEADER_BYTES
                    || body_at < meta_at
                    || body_at > buffer.len()
                    || body_bytes <= DIRECT_BODY_BYTES
                    || body_bytes > MAX_BODY_BYTES as usize
                {
                    panic!(
                        "frame_stream: ReadBodyDirectly has invalid spans meta_at={meta_at} \
                         body_at={body_at} body_bytes={body_bytes} at start={start}"
                    );
                }
                return tag.max(3);
            }
            FrameStep::OverBound(_) => return 4,
        }
    }
    tag.max(1)
}

fn check_whole(buffer: &[u8], start: usize, meta_at: usize, body_at: usize, frame_end: usize) {
    if meta_at != start + HEADER_BYTES
        || body_at < meta_at
        || frame_end < body_at
        || frame_end > buffer.len()
        || frame_end <= start
    {
        panic!(
            "frame_stream: WholeFrame has invalid spans start={start} meta_at={meta_at} \
             body_at={body_at} frame_end={frame_end} len={}",
            buffer.len()
        );
    }
}
