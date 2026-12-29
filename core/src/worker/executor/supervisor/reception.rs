//! What the reader task of a channel knows about the bytes that arrive: the
//! count of complete frames, and whether a frame is partly read. The slot
//! reads it to decide whether a due backstop may kill a child whose frames
//! are still arriving. Pure: every time is a parameter.

use tokio::time::Instant;

/// Where the reception of the child stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReceptionState {
    /// A frame is partly read. `last_byte_at` is the time of the last read
    /// that brought bytes.
    InFrame { last_byte_at: Instant },
    /// No frame is partly read. `last_frame_end` is the time of the last
    /// complete frame, or of the start of the channel when none came yet.
    Idle { last_frame_end: Instant },
}

/// The reception of one channel at one moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reception {
    /// The complete frames that the reader took from the socket since the
    /// channel started, whether the slot read them yet or not.
    pub frames_done: u64,
    pub state: ReceptionState,
}

impl Reception {
    /// The reception of a channel that started at `started_at`.
    pub fn starting(started_at: Instant) -> Self {
        Self {
            frames_done: 0,
            state: ReceptionState::Idle {
                last_frame_end: started_at,
            },
        }
    }

    /// A read brought bytes at `at`: a frame is in reception until the
    /// frames in the buffer are counted.
    pub fn note_bytes(&mut self, at: Instant) {
        self.state = ReceptionState::InFrame { last_byte_at: at };
    }

    /// A frame is complete at `at`.
    pub fn note_frame(&mut self, at: Instant) {
        self.frames_done = self.frames_done.saturating_add(1);
        self.state = ReceptionState::Idle { last_frame_end: at };
    }

    /// Every complete frame of the buffer is counted. When bytes of a next
    /// frame are left, that frame is in reception, and its last bytes came
    /// at `last_read_at`.
    pub fn note_partial_left(&mut self, last_read_at: Instant) {
        self.state = ReceptionState::InFrame {
            last_byte_at: last_read_at,
        };
    }
}
