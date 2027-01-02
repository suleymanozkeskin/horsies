//! Process-monotonic UUIDv7 client identities and deterministic engine UUIDv8
//! identities sharing a 48-bit big-endian UTC millisecond timestamp prefix.
//!
//! A client id is 48 bits of time, the version 7, a 12-bit counter, the variant,
//! the 12 bits of its placement group ([`super::placement_group`]) and 50 random
//! bits. An id in any group draws those 12 bits at random with the 50 behind
//! them. Engine ids and schedule fire ids keep 74 hash bits behind the time.

use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Utc};
use rand::Rng;
use sha2::{Digest, Sha256};
use uuid::{Uuid, Variant, Version};

use perennial_core_model::core::defaults::MAX_CLIENT_CLOCK_SKEW_SECS;

use super::placement_group::{IdPlacement, BELOW_GROUP_MASK};

/// The last time that the 48 bits of an id can hold.
pub(crate) const MAX_UNIX_MILLISECONDS: i64 = (1_i64 << 48) - 1;
const MAX_COUNTER: u16 = (1_u16 << 12) - 1;
/// The bits of the first counter of a millisecond: half of the 12-bit counter.
/// A random start spreads the ids that two processes make in one millisecond and
/// one group over 2,048 counter values, and at least 2,048 ids of one process
/// still fit into one millisecond before its time goes on by one.
const COUNTER_START_MASK: u16 = (1_u16 << 11) - 1;
const RAND_B_MASK: u64 = (1_u64 << 62) - 1;
/// The most milliseconds that the last id may be ahead of the clock for the
/// next id to go on from it: the clock skew that a send accepts. A send
/// refuses an id that is further ahead.
const MAX_AHEAD_MS: i64 = MAX_CLIENT_CLOCK_SKEW_SECS * 1_000;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Uuid7Error {
    #[error("millisecond clock is outside the 48-bit range")]
    ClockOutOfRange,
    #[error("entropy source exceeded 62 bits")]
    EntropyOutOfRange,
}

pub struct MonotonicUuid7Generator {
    clock_ms: Box<dyn FnMut() -> i64 + Send>,
    entropy_62_bits: Box<dyn FnMut() -> u64 + Send>,
    counter_start_bits: Box<dyn FnMut() -> u16 + Send>,
    last_ms: i64,
    counter: u16,
}

impl MonotonicUuid7Generator {
    /// A generator that reads `clock_ms` once for each id and takes the random
    /// bits of each id from `entropy_62_bits`. The counter of each new
    /// millisecond starts at 0.
    pub fn new(
        clock_ms: impl FnMut() -> i64 + Send + 'static,
        entropy_62_bits: impl FnMut() -> u64 + Send + 'static,
    ) -> Self {
        Self::with_counter_start(clock_ms, entropy_62_bits, || 0)
    }

    /// As [`Self::new`], and the first counter of each new millisecond comes
    /// from the low 11 bits of one draw of `counter_start_bits`.
    pub fn with_counter_start(
        clock_ms: impl FnMut() -> i64 + Send + 'static,
        entropy_62_bits: impl FnMut() -> u64 + Send + 'static,
        counter_start_bits: impl FnMut() -> u16 + Send + 'static,
    ) -> Self {
        Self {
            clock_ms: Box::new(clock_ms),
            entropy_62_bits: Box::new(entropy_62_bits),
            counter_start_bits: Box::new(counter_start_bits),
            last_ms: -1,
            counter: 0,
        }
    }

    pub fn system() -> Self {
        Self::with_counter_start(
            system_clock_ms,
            system_entropy_62_bits,
            system_counter_start_bits,
        )
    }

    /// The next id, in any group.
    ///
    /// Errors: [`Uuid7Error::ClockOutOfRange`] for a clock outside the 48-bit
    /// range; [`Uuid7Error::EntropyOutOfRange`] for an entropy source that gave
    /// more than 62 bits.
    pub fn mint(&mut self) -> Result<Uuid, Uuid7Error> {
        self.mint_placed(IdPlacement::AnyGroup)
    }

    /// The next id, placed by `placement`. The group does not take part in the
    /// order: the counter stands in front of it.
    ///
    /// Errors: as [`Self::mint`].
    pub fn mint_placed(&mut self, placement: IdPlacement) -> Result<Uuid, Uuid7Error> {
        let (milliseconds, counter) = self.advance()?;
        let entropy = (self.entropy_62_bits)();
        if entropy > RAND_B_MASK {
            return Err(Uuid7Error::EntropyOutOfRange);
        }
        Ok(client_id(
            milliseconds,
            counter,
            placed_random_bits(entropy, placement),
        ))
    }

    /// The millisecond and the counter of the next id, from one reading of the
    /// clock: no id waits for the clock.
    ///
    /// The ids of a process increase. A clock that stands still or goes back
    /// keeps the last millisecond, and a used-up counter takes the millisecond
    /// after it. One case ends the order: when the last millisecond is more
    /// than [`MAX_AHEAD_MS`] ahead of the clock, the clock was set back that
    /// far, and the next id takes the time of the clock. Each new millisecond
    /// starts its counter at a random value of 11 bits.
    fn advance(&mut self) -> Result<(i64, u16), Uuid7Error> {
        let now = (self.clock_ms)();
        validate_milliseconds(now)?;
        let goes_on = (0..=MAX_AHEAD_MS).contains(&(self.last_ms - now));
        let (milliseconds, counter) = match (goes_on, self.counter < MAX_COUNTER) {
            (false, _) => (now, self.counter_start()),
            (true, true) => (self.last_ms, self.counter + 1),
            (true, false) => (self.last_ms + 1, self.counter_start()),
        };
        validate_milliseconds(milliseconds)?;
        self.last_ms = milliseconds;
        self.counter = counter;
        Ok((milliseconds, counter))
    }

    /// The first counter of a new millisecond: the low 11 bits of one draw.
    fn counter_start(&mut self) -> u16 {
        (self.counter_start_bits)() & COUNTER_START_MASK
    }
}

/// The 62 bits behind the variant of a client id: all random for an id in any
/// group, or the group and 50 random bits. Pure.
fn placed_random_bits(entropy_62_bits: u64, placement: IdPlacement) -> u128 {
    match placement {
        IdPlacement::AnyGroup => u128::from(entropy_62_bits),
        IdPlacement::InGroup(group) => {
            group.id_bits() | (u128::from(entropy_62_bits) & BELOW_GROUP_MASK)
        }
    }
}

/// A client id (version 7) of `milliseconds`, `counter` and the 62 bits
/// `behind_variant`. The caller checked the range of each. Pure.
fn client_id(milliseconds: i64, counter: u16, behind_variant: u128) -> Uuid {
    let value = ((milliseconds as u128) << 80)
        | (0x7_u128 << 76)
        | (u128::from(counter) << 64)
        | (0b10_u128 << 62)
        | behind_variant;
    Uuid::from_u128(value)
}

fn validate_milliseconds(milliseconds: i64) -> Result<(), Uuid7Error> {
    if !(0..=MAX_UNIX_MILLISECONDS).contains(&milliseconds) {
        return Err(Uuid7Error::ClockOutOfRange);
    }
    Ok(())
}

fn system_clock_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before the Unix epoch")
        .as_millis() as i64
}

fn system_entropy_62_bits() -> u64 {
    rand::rng().next_u64() >> 2
}

fn system_counter_start_bits() -> u16 {
    (rand::rng().next_u32() >> 16) as u16
}

static PROCESS_GENERATOR: OnceLock<Mutex<MonotonicUuid7Generator>> = OnceLock::new();

/// A client id in any group, from the generator of the process.
///
/// Errors: as [`MonotonicUuid7Generator::mint`].
pub fn mint_task_id() -> Result<Uuid, Uuid7Error> {
    mint_task_id_placed(IdPlacement::AnyGroup)
}

/// A client id placed by `placement`, from the generator of the process.
///
/// Errors: as [`MonotonicUuid7Generator::mint`].
pub fn mint_task_id_placed(placement: IdPlacement) -> Result<Uuid, Uuid7Error> {
    PROCESS_GENERATOR
        .get_or_init(|| Mutex::new(MonotonicUuid7Generator::system()))
        .lock()
        .expect("UUIDv7 generator mutex poisoned")
        .mint_placed(placement)
}

pub fn mint_workflow_id() -> Result<Uuid, Uuid7Error> {
    mint_task_id()
}

/// A workflow run id placed by `placement`: the same form as a task run id.
///
/// Errors: as [`MonotonicUuid7Generator::mint`].
pub fn mint_workflow_id_placed(placement: IdPlacement) -> Result<Uuid, Uuid7Error> {
    mint_task_id_placed(placement)
}

pub fn uuid7_birth_at(value: Uuid) -> Option<DateTime<Utc>> {
    if value.get_version() != Some(Version::SortRand) {
        return None;
    }
    DateTime::from_timestamp_millis((value.as_u128() >> 80) as i64)
}

/// Mint a UUIDv7 carrying an explicit 48-bit Unix millisecond timestamp with
/// random counter and entropy bits, in any group.
pub fn mint_task_id_at(timestamp_ms: i64) -> Result<Uuid, Uuid7Error> {
    mint_task_id_at_placed(timestamp_ms, IdPlacement::AnyGroup)
}

/// Mint a UUIDv7 carrying an explicit 48-bit Unix millisecond timestamp with a
/// random counter, placed by `placement`.
///
/// Errors: [`Uuid7Error::ClockOutOfRange`] for a time outside the 48-bit range.
pub fn mint_task_id_at_placed(
    timestamp_ms: i64,
    placement: IdPlacement,
) -> Result<Uuid, Uuid7Error> {
    validate_milliseconds(timestamp_ms)?;
    let mut rng = rand::rng();
    let counter = (rng.next_u32() as u16) & MAX_COUNTER;
    let entropy = rng.next_u64() >> 2;
    Ok(client_id(
        timestamp_ms,
        counter,
        placed_random_bits(entropy, placement),
    ))
}

/// Domain tag for deterministic schedule fire UUIDv7 identifiers.
pub const DOMAIN_SCHEDULE_FIRE_ID: &[u8] = b"perennial:0.9:schedule_fire_id";

/// Fallible deterministic schedule fire UUIDv7 builder.
///
/// Layout:
/// - Bytes 0..6: 48-bit big-endian UTC Unix millisecond `fire_time.timestamp_millis()`
///   (matching `perennial_uuid_time()` and `uuid7_birth_at()`).
/// - Version nibble (bits 48..52): `7` (`0x7`).
/// - Variant bits (bits 64..66): RFC 9562 (`10`).
/// - Remaining 74 bits: leading 74 bits of length-prefixed SHA-256 over
///   `(DOMAIN_SCHEDULE_FIRE_ID, schedule_name, timestamp_ms_be)`.
///
/// The derived ID is invariant across restarts, concurrent schedulers, and
/// remove/re-create cycles for the same `(schedule_name, fire_time)`.
pub fn try_mint_schedule_fire_id(
    schedule_name: &str,
    fire_time: DateTime<Utc>,
) -> Result<Uuid, Uuid7Error> {
    let timestamp_ms = fire_time.timestamp_millis();
    validate_milliseconds(timestamp_ms)?;

    let ts_bytes = timestamp_ms.to_be_bytes();
    let mut hasher = Sha256::new();
    hasher.update((DOMAIN_SCHEDULE_FIRE_ID.len() as u64).to_be_bytes());
    hasher.update(DOMAIN_SCHEDULE_FIRE_ID);
    hasher.update(2_u64.to_be_bytes());
    hasher.update((schedule_name.len() as u64).to_be_bytes());
    hasher.update(schedule_name.as_bytes());
    hasher.update((ts_bytes.len() as u64).to_be_bytes());
    hasher.update(ts_bytes);
    let hash = hasher.finalize();

    let ts = timestamp_ms as u64;
    let mut bytes = [0_u8; 16];
    bytes[0] = ((ts >> 40) & 0xff) as u8;
    bytes[1] = ((ts >> 32) & 0xff) as u8;
    bytes[2] = ((ts >> 24) & 0xff) as u8;
    bytes[3] = ((ts >> 16) & 0xff) as u8;
    bytes[4] = ((ts >> 8) & 0xff) as u8;
    bytes[5] = (ts & 0xff) as u8;
    // Version nibble 7 + 4 hash bits.
    bytes[6] = 0x70 | (hash[0] & 0x0f);
    bytes[7] = hash[1];
    // RFC variant bits 10xx + 6 hash bits.
    bytes[8] = 0x80 | (hash[2] & 0x3f);
    bytes[9..16].copy_from_slice(&hash[3..10]);
    Ok(Uuid::from_bytes(bytes))
}

/// Deterministic schedule fire UUIDv7 builder.
///
/// # Panics
///
/// Panics if `fire_time.timestamp_millis()` is outside the 48-bit unsigned
/// millisecond range (`0..=281_474_976_710_655`).
pub fn mint_schedule_fire_id(schedule_name: &str, fire_time: DateTime<Utc>) -> Uuid {
    try_mint_schedule_fire_id(schedule_name, fire_time)
        .expect("schedule fire_time must fit 48-bit unsigned milliseconds")
}

/// Fallible deterministic engine-made UUIDv8 builder.
///
/// Layout:
/// - Bytes 0..6: 48-bit big-endian UTC Unix millisecond `timestamp_ms`
///   (matching `perennial_uuid_time()`).
/// - Version nibble (bits 48..52): `8` (`0x8`).
/// - Variant bits (bits 64..66): RFC 9562 (`10`).
/// - Remaining 74 bits: leading 74 bits of length-prefixed SHA-256 over
///   `(domain, parts)`.
pub fn try_mint_engine_v8_id(
    timestamp_ms: i64,
    domain: &[u8],
    parts: &[&[u8]],
) -> Result<Uuid, Uuid7Error> {
    validate_milliseconds(timestamp_ms)?;
    let mut hasher = Sha256::new();
    hasher.update((domain.len() as u64).to_be_bytes());
    hasher.update(domain);
    hasher.update((parts.len() as u64).to_be_bytes());
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    let hash = hasher.finalize();

    let ts = timestamp_ms as u64;
    let mut bytes = [0_u8; 16];
    bytes[0] = ((ts >> 40) & 0xff) as u8;
    bytes[1] = ((ts >> 32) & 0xff) as u8;
    bytes[2] = ((ts >> 24) & 0xff) as u8;
    bytes[3] = ((ts >> 16) & 0xff) as u8;
    bytes[4] = ((ts >> 8) & 0xff) as u8;
    bytes[5] = (ts & 0xff) as u8;
    // Version nibble 8 + 4 hash bits.
    bytes[6] = 0x80 | (hash[0] & 0x0f);
    // Remaining 8 bits of custom_a.
    bytes[7] = hash[1];
    // RFC variant bits 10xx + 6 hash bits.
    bytes[8] = 0x80 | (hash[2] & 0x3f);
    // Remaining 56 hash bits.
    bytes[9..16].copy_from_slice(&hash[3..10]);
    Ok(Uuid::from_bytes(bytes))
}

/// Deterministic engine-made UUIDv8 builder preserving the exact 48-bit UTC
/// millisecond prefix so `perennial_uuid_time()` extracts `timestamp_ms`.
///
/// # Panics
///
/// Panics if `timestamp_ms` is outside the 48-bit unsigned millisecond range
/// (`0..=281_474_976_710_655`).
pub fn mint_engine_v8_id(timestamp_ms: i64, domain: &[u8], parts: &[&[u8]]) -> Uuid {
    try_mint_engine_v8_id(timestamp_ms, domain, parts)
        .expect("engine UUIDv8 timestamp_ms must fit 48-bit unsigned milliseconds")
}

/// Whether `value` is a valid client-minted RFC 9562 UUIDv7.
pub fn is_client_uuid7(value: Uuid) -> bool {
    value.get_version() == Some(Version::SortRand) && value.get_variant() == Variant::RFC4122
}

/// Whether `value` is a valid engine-minted RFC 9562 UUIDv8.
pub fn is_engine_uuid8(value: Uuid) -> bool {
    value.get_version() == Some(Version::Custom) && value.get_variant() == Variant::RFC4122
}

/// Extract the UTC birth timestamp from either a client UUIDv7 or an engine
/// UUIDv8.
pub fn uuid_time_birth_at(value: Uuid) -> Option<DateTime<Utc>> {
    if is_client_uuid7(value) || is_engine_uuid8(value) {
        DateTime::from_timestamp_millis((value.as_u128() >> 80) as i64)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::periods::uuid_timestamp_millis;

    #[test]
    fn mint_task_id_is_monotonic_and_version_7() {
        let a = mint_task_id().unwrap();
        let b = mint_task_id().unwrap();
        assert!(is_client_uuid7(a));
        assert!(is_client_uuid7(b));
        assert!(!is_engine_uuid8(a));
        assert!(b > a);
        assert!(uuid7_birth_at(a).is_some());
    }

    #[test]
    fn the_id_of_a_fire_and_an_engine_id_are_their_stored_values() {
        // The value is computed outside this crate, from the form that the function documents. A stored digest must not change.
        let ts_ms: i64 = 1_796_688_123_456;
        let fire_time = DateTime::<Utc>::from_timestamp_millis(ts_ms).expect("a time");
        assert_eq!(
            mint_schedule_fire_id("nightly report", fire_time).to_string(),
            "01a252f5-1640-706a-b551-3762fe7b3b11"
        );
        assert_eq!(
            mint_engine_v8_id(
                ts_ms,
                b"perennial:step_task",
                &[b"0123456789abcdef", &7_i32.to_be_bytes()],
            )
            .to_string(),
            "01a252f5-1640-8329-9862-8258a10034ce"
        );
    }

    #[test]
    fn engine_v8_id_preserves_timestamp_version_variant_and_determinism() {
        let ts_ms: i64 = 1_796_688_123_456;
        let run_id = mint_task_id_at(ts_ms).unwrap();
        let step_seq = 7_i32.to_be_bytes();

        let id_a = mint_engine_v8_id(
            ts_ms,
            b"perennial:step_task",
            &[run_id.as_bytes(), &step_seq],
        );
        let id_b = mint_engine_v8_id(
            ts_ms,
            b"perennial:step_task",
            &[run_id.as_bytes(), &step_seq],
        );
        assert_eq!(id_a, id_b);
        assert!(is_engine_uuid8(id_a));
        assert!(!is_client_uuid7(id_a));
        assert_eq!(id_a.get_version_num(), 8);
        assert_eq!(id_a.get_variant(), Variant::RFC4122);
        assert_eq!(uuid_timestamp_millis(id_a), ts_ms);
        assert_eq!(
            uuid_time_birth_at(id_a),
            DateTime::from_timestamp_millis(ts_ms)
        );
        assert_eq!(uuid7_birth_at(id_a), None);

        // Domain separation and framing boundaries produce distinct IDs.
        let other_domain = mint_engine_v8_id(
            ts_ms,
            b"perennial:child_wf",
            &[run_id.as_bytes(), &step_seq],
        );
        assert_ne!(id_a, other_domain);

        let frame_a = mint_engine_v8_id(ts_ms, b"dom", &[b"ab", b"c"]);
        let frame_b = mint_engine_v8_id(ts_ms, b"dom", &[b"a", b"bc"]);
        assert_ne!(frame_a, frame_b);

        // Out-of-range timestamps are rejected by fallible builder.
        assert_eq!(
            try_mint_engine_v8_id(-1, b"dom", &[]),
            Err(Uuid7Error::ClockOutOfRange)
        );
        assert_eq!(
            try_mint_engine_v8_id(MAX_UNIX_MILLISECONDS + 1, b"dom", &[]),
            Err(Uuid7Error::ClockOutOfRange)
        );
    }

    #[test]
    fn schedule_fire_id_is_deterministic_uuid7_at_fire_time() {
        let fire_time = DateTime::from_timestamp(1_796_688_123, 0).unwrap();
        let id_a = mint_schedule_fire_id("nightly-billing", fire_time);
        let id_b = mint_schedule_fire_id("nightly-billing", fire_time);
        assert_eq!(id_a, id_b);
        assert!(is_client_uuid7(id_a));
        assert!(!is_engine_uuid8(id_a));
        assert_eq!(id_a.get_version_num(), 7);
        assert_eq!(id_a.get_variant(), Variant::RFC4122);
        assert_eq!(uuid7_birth_at(id_a), Some(fire_time));
        assert_eq!(uuid_timestamp_millis(id_a), fire_time.timestamp_millis());

        let other_name = mint_schedule_fire_id("hourly-billing", fire_time);
        assert_ne!(id_a, other_name);

        let other_time = mint_schedule_fire_id(
            "nightly-billing",
            DateTime::from_timestamp(1_796_688_124, 0).unwrap(),
        );
        assert_ne!(id_a, other_time);
        assert!(other_time > id_a);

        let before_epoch = DateTime::from_timestamp(-1, 0).unwrap();
        assert_eq!(
            try_mint_schedule_fire_id("nightly-billing", before_epoch),
            Err(Uuid7Error::ClockOutOfRange)
        );
    }

    #[test]
    fn ids_stay_increasing_across_a_repeated_and_a_backward_clock_reading() {
        let readings =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from([
                1_000_i64, 1_000, 999, 1_001,
            ])));
        let clock = std::sync::Arc::clone(&readings);
        let mut generator = MonotonicUuid7Generator::new(
            move || clock.lock().unwrap().pop_front().expect("a reading"),
            || 7,
        );

        let ids: Vec<Uuid> = (0..4).map(|_| generator.mint().unwrap()).collect();

        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "{ids:?}");
        let birth = |id: Uuid| uuid7_birth_at(id).unwrap().timestamp_millis();
        assert_eq!(
            ids.iter().map(|id| birth(*id)).collect::<Vec<_>>(),
            [1_000, 1_000, 1_000, 1_001],
            "a repeated or backward reading keeps the last millisecond"
        );
    }

    /// A clock that reads `first` for the first `readings` readings and `then`
    /// after them, and the count of its readings.
    fn clock_that_moves_after(
        first: i64,
        readings: usize,
        then: i64,
    ) -> (
        impl FnMut() -> i64 + Send + 'static,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = std::sync::Arc::clone(&count);
        let clock = move || {
            let reading = counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            match reading < readings {
                true => first,
                false => then,
            }
        };
        (clock, count)
    }

    fn birth_ms(id: Uuid) -> i64 {
        uuid7_birth_at(id).expect("a UUIDv7").timestamp_millis()
    }

    /// The clock stands still while the counter of its millisecond is used up,
    /// and for 1,000 readings more: a generator that waits for the clock gives
    /// the id after them the time 9,000.
    #[test]
    fn an_id_after_a_used_up_counter_takes_the_next_millisecond_and_does_not_wait_for_the_clock() {
        let ids_of_a_millisecond = usize::from(MAX_COUNTER) + 1;
        let (clock, readings) = clock_that_moves_after(1_000, ids_of_a_millisecond + 1_000, 9_000);
        let mut generator = MonotonicUuid7Generator::new(clock, || 0);

        let ids: Vec<Uuid> = (0..=ids_of_a_millisecond)
            .map(|_| generator.mint().unwrap())
            .collect();

        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(birth_ms(ids[ids_of_a_millisecond - 1]), 1_000);
        assert_eq!(birth_ms(ids[ids_of_a_millisecond]), 1_001);
        assert_eq!(
            readings.load(std::sync::atomic::Ordering::SeqCst),
            ids.len(),
            "one reading of the clock for each id"
        );
    }

    #[test]
    fn a_clock_that_is_set_back_by_more_than_the_accepted_skew_gives_the_next_id_its_time() {
        let right = 1_796_688_123_456;
        for (ahead, next_birth) in [
            (MAX_AHEAD_MS, right + MAX_AHEAD_MS),
            (MAX_AHEAD_MS + 1, right),
            (3_600_000, right),
        ] {
            let (clock, _readings) = clock_that_moves_after(right + ahead, 1, right);
            let mut generator = MonotonicUuid7Generator::new(clock, || 0);

            let before = generator.mint().unwrap();
            let after = generator.mint().unwrap();

            assert_eq!(birth_ms(before), right + ahead);
            assert_eq!(birth_ms(after), next_birth, "{ahead} ms ahead");
        }
    }

    #[test]
    fn an_id_past_the_last_millisecond_of_the_format_is_refused() {
        let ids_of_a_millisecond = usize::from(MAX_COUNTER) + 1;
        let last = MAX_UNIX_MILLISECONDS;
        let (clock, _readings) = clock_that_moves_after(last, ids_of_a_millisecond + 1, last + 1);
        let mut generator = MonotonicUuid7Generator::new(clock, || 0);
        for _ in 0..ids_of_a_millisecond {
            generator.mint().unwrap();
        }
        assert_eq!(generator.mint(), Err(Uuid7Error::ClockOutOfRange));
    }

    // ---- The placement group in a client id ----

    use super::super::placement_group::{PlacementGroup, PLACEMENT_GROUP_COUNT};
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    fn group_of_number(number: u16) -> PlacementGroup {
        PlacementGroup::of_id(Uuid::from_u128(u128::from(number) << 50))
    }

    fn counter_of(id: Uuid) -> u16 {
        u16::try_from((id.as_u128() >> 64) & u128::from(MAX_COUNTER)).expect("12 bits")
    }

    #[test]
    fn an_id_minted_in_each_group_reads_back_its_group_version_time_and_counter() {
        let first_ms = 1_796_688_123_456_i64;
        let mut tick = first_ms;
        let mut generator = MonotonicUuid7Generator::with_counter_start(
            move || {
                tick += 1;
                tick
            },
            || RAND_B_MASK,
            || 5,
        );
        for number in 0..PLACEMENT_GROUP_COUNT {
            let group = group_of_number(number);
            let id = generator.mint_placed(IdPlacement::InGroup(group)).unwrap();
            let at = mint_task_id_at_placed(first_ms, IdPlacement::InGroup(group)).unwrap();
            for id in [id, at] {
                assert_eq!(PlacementGroup::of_id(id), group);
                assert!(is_client_uuid7(id));
            }
            assert_eq!(birth_ms(id), first_ms + 1 + i64::from(number));
            assert_eq!(birth_ms(at), first_ms);
            assert_eq!(counter_of(id), 5);
            // The 50 random bits behind the group stay: all ones from this source.
            assert_eq!(id.as_u128() & ((1 << 50) - 1), (1 << 50) - 1);
            // Control: a reader one bit lower reads (2n + 1) mod 4,096, which is n only for 4,095.
            let shifted = u16::try_from((id.as_u128() >> 49) & 0xFFF).expect("12 bits");
            assert_eq!(shifted == number, number == 0xFFF);
        }
    }

    #[test]
    fn ids_of_one_millisecond_sort_by_counter_and_not_by_group() {
        let mut generator = MonotonicUuid7Generator::new(|| 1_000, || 0);
        let high = generator
            .mint_placed(IdPlacement::InGroup(group_of_number(4_095)))
            .unwrap();
        let low = generator
            .mint_placed(IdPlacement::InGroup(group_of_number(0)))
            .unwrap();
        let any = generator.mint().unwrap();
        assert!(high < low && low < any, "{high} {low} {any}");
        assert_eq!(
            [counter_of(high), counter_of(low), counter_of(any)],
            [0, 1, 2]
        );
    }

    #[test]
    fn a_new_millisecond_and_a_used_up_counter_start_the_counter_at_the_drawn_value() {
        let draws = std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from([
            0xFFFF_u16, 0x0123, 0x07FF,
        ])));
        let source = std::sync::Arc::clone(&draws);
        let ids_in_the_first = usize::from(MAX_COUNTER - COUNTER_START_MASK) + 1;
        let (clock, _readings) = clock_that_moves_after(1_000, ids_in_the_first + 1, 2_000);
        let mut generator = MonotonicUuid7Generator::with_counter_start(
            clock,
            || 0,
            move || source.lock().unwrap().pop_front().expect("a draw"),
        );
        let ids: Vec<Uuid> = (0..ids_in_the_first + 2)
            .map(|_| generator.mint().unwrap())
            .collect();

        // 0xFFFF keeps its low 11 bits: 2,047, and the millisecond holds 2,049 ids up to 4,095.
        assert_eq!(counter_of(ids[0]), COUNTER_START_MASK);
        assert_eq!(counter_of(ids[ids_in_the_first - 1]), MAX_COUNTER);
        assert!(ids_in_the_first >= 2_048);
        assert_eq!(birth_ms(ids[ids_in_the_first - 1]), 1_000);
        // The used-up counter takes the next millisecond and the second draw.
        assert_eq!(birth_ms(ids[ids_in_the_first]), 1_001);
        assert_eq!(counter_of(ids[ids_in_the_first]), 0x0123);
        // A new reading of the clock starts at the third draw.
        assert_eq!(birth_ms(ids[ids_in_the_first + 1]), 2_000);
        assert_eq!(counter_of(ids[ids_in_the_first + 1]), 0x07FF);
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(
            draws.lock().unwrap().is_empty(),
            "one draw for each new millisecond"
        );
    }

    /// Equal ids of `processes` generators that each mint one id in each of
    /// `milliseconds` milliseconds, all in one group, with `random_bits` of
    /// entropy behind the group and a seeded source for each generator.
    fn equal_ids_in_one_group(processes: u64, milliseconds: i64, random_bits: u32) -> usize {
        let group = IdPlacement::InGroup(group_of_number(1_234));
        let mut ids = Vec::new();
        for process in 0..processes {
            let mut tick = 1_796_688_000_000_i64;
            let mut entropy = StdRng::seed_from_u64(process);
            let mut starts = StdRng::seed_from_u64(1_000_000 + process);
            let mut generator = MonotonicUuid7Generator::with_counter_start(
                move || {
                    tick += 1;
                    tick
                },
                move || entropy.next_u64() >> (64 - random_bits),
                move || (starts.next_u32() >> 16) as u16,
            );
            for _ in 0..milliseconds {
                ids.push(generator.mint_placed(group).unwrap());
            }
        }
        let all = ids.len();
        ids.sort_unstable();
        ids.dedup();
        all - ids.len()
    }

    /// 1,000 processes, one id each in each of 1,000 milliseconds, all in one
    /// group: the worst case of a keyed load. Two ids meet only with the same
    /// millisecond, counter start (1 in 2,048) and random bits.
    #[test]
    fn equal_ids_in_one_group_are_as_many_as_the_calculation_says() {
        assert_eq!(equal_ids_in_one_group(1_000, 1_000, 50), 0);
        // Control: with 8 random bits the calculation gives
        // 1,000 * (1,000 * 999 / 2) / 2,048 / 256 = 952.7 equal ids.
        let found = equal_ids_in_one_group(1_000, 1_000, 8);
        let expected = 952.7_f64;
        let spread = 5.0 * expected.sqrt();
        assert!(
            (f64::from(u32::try_from(found).expect("a count")) - expected).abs() <= spread,
            "{found} equal ids, {expected} calculated"
        );
    }

    #[test]
    fn ids_in_any_group_spread_over_the_4096_groups() {
        let mut entropy = StdRng::seed_from_u64(42);
        let mut generator =
            MonotonicUuid7Generator::new(|| 1_796_688_000_000, move || entropy.next_u64() >> 2);
        let ids = 1_000_000_u32;
        let mut counts = vec![0_u32; usize::from(PLACEMENT_GROUP_COUNT)];
        for _ in 0..ids {
            let id = generator.mint().unwrap();
            counts[usize::from(PlacementGroup::of_id(id).number())] += 1;
        }
        let mean = f64::from(ids) / f64::from(PLACEMENT_GROUP_COUNT);
        let chi_square: f64 = counts
            .iter()
            .map(|count| (f64::from(*count) - mean).powi(2) / mean)
            .sum();
        let freedom = f64::from(PLACEMENT_GROUP_COUNT - 1);
        let spread = 6.0 * (2.0 * freedom).sqrt();
        assert!(
            (chi_square - freedom).abs() <= spread,
            "chi-square {chi_square} against {freedom} degrees of freedom"
        );
    }
}
