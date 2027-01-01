//! Which member of a union of records an object is.
//!
//! The choice needs the names of all members of the object and its literal values, so the scan goes over the whole object
//! before the check of the chosen record reads it. It can stop between two values and go on later.

use std::ops::Range;

use super::check::{check_literal_set, CheckFailure, LiteralMatch};
use super::{CompiledUnionMember, NodeId};
use crate::core::codec::strict_read::{
    KeySpan, KeyTracker, ObjectKeyMark, SkipStop, StrictJsonError, StrictScanner, TextRule,
    ValueSkip,
};

/// A member of the scanned object: its name, and where its value stands.
type ScannedMember = (KeySpan, Range<usize>);

/// The lists of a scan. The checker keeps them for the next one, so a scan allocates nothing once they are long enough.
#[derive(Default)]
pub(super) struct UnionScanBuffers {
    members: Vec<ScannedMember>,
    /// The places, in the list of the union, of the members whose literals allow the object.
    allowed: Vec<usize>,
    /// The skip of the value of a member: one after the other.
    skip: ValueSkip,
}

/// Which member of a union an object is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordUnionMatch {
    One(NodeId),
    None,
    Several,
}

/// What the scan reads next.
enum ScanPlace {
    MemberName,
    /// The value of the member `key`, which begins at `start`.
    Value {
        key: KeySpan,
        start: usize,
    },
    /// The object is read to its end.
    End,
}

/// The scan of one object for the choice of its union member.
pub(super) struct UnionMemberScan {
    /// The node of the union.
    pub(super) node: NodeId,
    /// Where the object begins.
    pub(super) start: usize,
    /// The containers around the object.
    base_depth: usize,
    names: ObjectKeyMark,
    buffers: UnionScanBuffers,
    place: ScanPlace,
}

impl UnionMemberScan {
    /// Begins at the opening brace.
    pub(super) fn begin(
        scanner: &mut StrictScanner<'_>,
        keys: &KeyTracker,
        node: NodeId,
        base_depth: usize,
        mut buffers: UnionScanBuffers,
    ) -> Self {
        buffers.members.clear();
        buffers.allowed.clear();
        buffers.skip.serve(base_depth + 1);
        let start = scanner.pos();
        scanner.set_pos(start + 1);
        let place = if scanner.consume_byte(b'}') {
            ScanPlace::End
        } else {
            ScanPlace::MemberName
        };
        Self {
            node,
            start,
            base_depth,
            names: keys.enter(),
            buffers,
            place,
        }
    }

    /// Reads on, and takes one from `values_left` for each value, also for each one inside a member. `Ended`: the scanner
    /// stands after the object. After an error the scan is over.
    pub(super) fn advance(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        keys: &mut KeyTracker,
        rule: TextRule,
        values_left: &mut u32,
    ) -> Result<SkipStop, StrictJsonError> {
        loop {
            match self.place {
                ScanPlace::End => return Ok(SkipStop::Ended),
                ScanPlace::MemberName => {
                    let key = scanner.read_member_name(keys, &mut self.names, rule)?;
                    scanner.skip_ws();
                    self.place = ScanPlace::Value {
                        key,
                        start: scanner.pos(),
                    };
                }
                ScanPlace::Value { key, start } => {
                    let UnionScanBuffers { members, skip, .. } = &mut self.buffers;
                    match skip.advance(scanner, keys, rule, values_left)? {
                        SkipStop::Paused => return Ok(SkipStop::Paused),
                        SkipStop::Ended => members.push((key, start..scanner.pos())),
                    }
                    self.place = if scanner.consume_byte(b',') {
                        ScanPlace::MemberName
                    } else if scanner.consume_byte(b'}') {
                        ScanPlace::End
                    } else {
                        return Err(scanner.unexpected());
                    };
                }
            }
        }
    }

    /// The member that the read object is, by the 2 steps of `RECORD_UNION_MEMBERS_OVERLAP`, as `RecordUnion.choose` of the
    /// TypeScript client:
    ///
    /// 1. The members whose literal fields allow the values of the object. None: no match. One: that member, so the check of
    ///    its record names a missing or an extra field.
    /// 2. Of two or more, the ones that know each name of the object and require no other name.
    pub(super) fn choose(
        &mut self,
        input: &[u8],
        keys: &mut KeyTracker,
        scratch: &mut Vec<u8>,
        members: &[CompiledUnionMember],
        rule: TextRule,
    ) -> Result<RecordUnionMatch, CheckFailure> {
        for (place, member) in members.iter().enumerate() {
            if self.literals_allow(input, keys, scratch, member, rule)? {
                self.buffers.allowed.push(place);
            }
        }
        if let [only] = self.buffers.allowed[..] {
            return Ok(RecordUnionMatch::One(members[only].node));
        }
        let mut fitting = self
            .buffers
            .allowed
            .iter()
            .map(|place| &members[*place])
            .filter(|member| self.names_fit(input, keys, member));
        Ok(match (fitting.next(), fitting.next()) {
            (None, _) => RecordUnionMatch::None,
            (Some(member), None) => RecordUnionMatch::One(member.node),
            (Some(_), Some(_)) => RecordUnionMatch::Several,
        })
    }

    /// Gives back what the scan holds: its names in `keys`, and its lists for the next scan.
    pub(super) fn close(self, keys: &mut KeyTracker) -> UnionScanBuffers {
        keys.exit(self.names);
        self.buffers
    }

    fn literals_allow(
        &self,
        input: &[u8],
        keys: &mut KeyTracker,
        scratch: &mut Vec<u8>,
        member: &CompiledUnionMember,
        rule: TextRule,
    ) -> Result<bool, CheckFailure> {
        for (name, literals) in &member.literals {
            let held = self
                .buffers
                .members
                .iter()
                .find(|(key, _)| keys.span_str(input, *key) == name.as_str());
            let Some((_, value)) = held else {
                continue;
            };
            let mut scanner = StrictScanner::new(&input[value.clone()]);
            let found = check_literal_set(
                &mut scanner,
                keys,
                scratch,
                literals,
                false,
                rule,
                self.base_depth + 1,
            )?;
            if matches!(found, LiteralMatch::No) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn names_fit(&self, input: &[u8], keys: &KeyTracker, member: &CompiledUnionMember) -> bool {
        let names = self
            .buffers
            .members
            .iter()
            .map(|(key, _)| keys.span_str(input, *key));
        names.clone().all(|name| member.known.contains(name))
            && member
                .required
                .iter()
                .all(|required| names.clone().any(|name| name == required.as_str()))
    }
}
