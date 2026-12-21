"""Copies the reconciled stub surface (spec/rust/horsies/src) into the crate and re-applies the base-layer edits.

Usage (from clients/rust): python3 -I scripts/adopt_stub.py [--api-dir <path to spec>]
With no `--api-dir`, reads `spec/` at the repository root.
Then rerun scripts/gen_code_sets.py, gen_mirror.py and gen_blocking.py. Fails on a missing anchor: the stub changed
where an edit applies, so the edit is read again by hand.
"""
import re, sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
DEFAULT_API_DIR=Path(__file__).resolve().parents[3]/"spec"
if "--api-dir" in sys.argv:
    index=sys.argv.index("--api-dir")
    if index+1>=len(sys.argv):
        raise SystemExit("usage: adopt_stub.py [--api-dir <path to spec>]")
    API_DIR=Path(sys.argv[index+1])
else:
    API_DIR=DEFAULT_API_DIR
STUB=str(API_DIR).rstrip("/")+'/rust/horsies/src/'
CRATE=str(HERE.parent/'horsies'/'src')+'/'
FILES=['client','context','definitions','graph','outcomes','reasons','runs','testing','lib']
text={f:open(STUB+f+'.rs').read() for f in FILES}
def rep(f,a,b,count=1):
    if a not in text[f]: raise SystemExit(f"{f}: anchor missing: {a[:90]!r}")
    text[f]=text[f].replace(a,b,count)
# --- serde marker impls become bodies
SER='''{
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}'''
DE='''{
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }
}'''
for f in FILES:
    s=text[f]
    s=re.sub(r"(impl(?:<[^{}]*?>)? serde::Serialize for [^{}\n]*?)\s*\{\}",lambda m:m.group(1)+" "+SER,s)
    s=re.sub(r"(impl(?:<[^{}]*?>)? serde::Deserialize<'de> for [^{}]*?)\s*\{\}",lambda m:m.group(1)+" "+DE,s)
    s=re.sub(r"(serde::Deserialize<'de>\s+for [^{}]*?>)\n\{\n\}",lambda m:m.group(1)+"\n"+DE,s)
    s=re.sub(r"(serde::Serialize\n    for [^{}]*?>)\n\{\n\}",lambda m:m.group(1)+"\n"+SER,s)
    text[f]=s
# --- lib.rs
rep('lib','''            pub fn text(self) -> &'static str {
                unimplemented!("API v10 design crate")
            }
        }

        impl std::fmt::Display for $name {''','''            pub fn text(self) -> &'static str {
                crate::code_sets::ReasonCode::from(self).text()
            }
        }

        impl std::fmt::Display for $name {''')
rep('lib','''        impl From<$name> for crate::code_sets::ReasonCode {
            fn from(code: $name) -> crate::code_sets::ReasonCode {
                unimplemented!("API v10 design crate")
            }
        }
    )*};
}
''','''    )*};
}

/// `From` a catalog into `ReasonCode`, variant by variant: a variant that `ReasonCode` lacks fails the build.
macro_rules! into_reason_code {
    ($name:ident { $($variant:ident),* $(,)? }) => {
        impl From<$name> for crate::code_sets::ReasonCode {
            fn from(code: $name) -> crate::code_sets::ReasonCode {
                match code { $($name::$variant => crate::code_sets::ReasonCode::$variant,)* }
            }
        }
    };
}
''')
rep('lib','''        impl crate::reasons::CodeSet for $name {
            type Catalog = $catalog;
            fn catalog(self) -> $catalog {
                self.into()
            }
        }
        impl $name {''','''        impl crate::reasons::CodeSet for $name {
            type Catalog = $catalog;
            fn catalog(self) -> $catalog {
                self.into()
            }
        }
        impl $name {
            /// Every code of the set.
            pub const ALL: &'static [$name] = &[$($name::$variant),*];
        }
        impl TryFrom<$catalog> for $name {
            type Error = crate::reasons::CodeOutsideSet;
            /// The code as a member of this set. A code that the set does not list is refused with its text.
            fn try_from(code: $catalog) -> Result<$name, crate::reasons::CodeOutsideSet> {
                match $name::ALL.iter().copied().find(|member| $catalog::from(*member) == code) {
                    Some(member) => Ok(member),
                    None => Err(crate::reasons::CodeOutsideSet {
                        code: crate::code_sets::ReasonCode::from(code),
                        set: stringify!($name),
                    }),
                }
            }
        }
        impl $name {''')
rep('lib',"mod definitions;\n","mod definitions;\nmod error_codec;\n")
rep('lib',"mod graph;\n","mod graph;\nmod link;\nmod mirror;\n")
rep('lib',"mod reasons;\n","mod reasons;\nmod refusal_map;\nmod registry;\n")
rep('lib',"mod testing;\n","mod testing;\nmod wire;\n")
rep('lib',"pub(crate) mod sealed {\n    pub trait Sealed {}\n}","pub(crate) mod sealed {\n    pub trait Sealed {}\n\n    /// The time bound that a [`TimeBound`](crate::TimeBound) holds. The trait is unnameable outside the crate.\n    pub trait BoundSource {\n        fn to_bound(&self) -> crate::registry::Bound;\n    }\n}")
rep('lib','#![allow(unused_variables, dead_code)]','''#![allow(unused_variables, dead_code)]
#![allow(
    clippy::result_large_err,
    clippy::type_complexity,
    clippy::needless_pass_by_value,
    clippy::new_without_default,
    clippy::large_enum_variant,
    reason = "the failure enums and the signatures of the frozen v10 surface (definitions, calls and configs by value) are large and nested; the client does not change them"
)]''')
# --- reasons.rs
rep('reasons','''    pub fn text(self) -> &'static str {
        unimplemented!("API v10 design crate")
    }
}

impl fmt::Display for RetryCondition''','''    pub fn text(self) -> &'static str {
        match self {
            Self::AfterCallChange => "AFTER_CALL_CHANGE",
            Self::Never => "NEVER",
            Self::AfterDeploymentChange => "AFTER_DEPLOYMENT_CHANGE",
            Self::Later => "LATER",
            Self::AfterTargetStateChange => "AFTER_TARGET_STATE_CHANGE",
            Self::OnlyAsRepeat => "ONLY_AS_REPEAT",
            Self::SameCallAgain => "SAME_CALL_AGAIN",
            Self::ReconcileByIds => "RECONCILE_BY_IDS",
            Self::AfterCallerTransactionRestart => "AFTER_CALLER_TRANSACTION_RESTART",
        }
    }
}

impl fmt::Display for RetryCondition''')
rep('reasons','''// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds''','''/// A code that a call cannot give: the core gave a code that the exact code set of the call does not list. It is a
/// defect of the core or of the model, never an answer of the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodeOutsideSet {
    /// The code that the core gave.
    pub code: ReasonCode,
    /// The exact code set that does not list it.
    pub set: &'static str,
}

impl fmt::Display for CodeOutsideSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the code {} is outside the code set {}", self.code, self.set)
    }
}

impl std::error::Error for CodeOutsideSet {}

// ---------------------------------------------------------------------------------------------------------------------
// The three infrastructure kinds''')
rep('reasons','''reason_kind!(TransientError => Later, DeployError => AfterDeploymentChange, InvalidCall => AfterCallChange);
''','''reason_kind!(TransientError => Later, DeployError => AfterDeploymentChange, InvalidCall => AfterCallChange);

macro_rules! narrow_reason {
    ($($name:ident { $($field:ident),* }),* $(,)?) => {$(
        impl<C: CodeSet> $name<C> {
            /// The same reason with a code of a narrower set. A code that the narrower set does not list gives the
            /// reason back unchanged.
            pub(crate) fn narrow<N: CodeSet + TryFrom<C>>(self) -> Result<$name<N>, $name<C>> {
                match N::try_from(self.code) {
                    Ok(code) => Ok($name { code, $($field: self.$field,)* subject: self.subject, detail: self.detail }),
                    Err(_) => Err(self),
                }
            }
        }
    )*};
}

narrow_reason!(TransientError {}, DeployError {}, InvalidCall { field });
''')
rep('reasons','''impl<C: CodeSet> std::error::Error for CallerTransactionFailed<C> {}
''','''impl<C: CodeSet> std::error::Error for CallerTransactionFailed<C> {}

impl<C: CodeSet> CallerTransactionFailed<C> {
    /// The same reason with a cause of a narrower set. A cause that the narrower set does not list gives the reason
    /// back unchanged.
    pub(crate) fn narrow<N: CodeSet + TryFrom<C>>(self) -> Result<CallerTransactionFailed<N>, CallerTransactionFailed<C>> {
        match N::try_from(self.cause) {
            Ok(cause) => Ok(CallerTransactionFailed { cause, subject: self.subject, detail: self.detail }),
            Err(_) => Err(self),
        }
    }
}
''')
rep('reasons','''/// The repair of a lost write with no key (a signal with no dedup key too)''','''impl<K> LostReply<K> {
    /// A lost reply with its retry value. Only the base layer makes one, from a core refusal.
    pub(crate) fn new(subject: ReasonSubject, detail: String, retry: RetryCondition) -> LostReply<K> {
        LostReply { subject, detail, retry, repair: std::marker::PhantomData }
    }
}

/// The repair of a lost write with no key (a signal with no dedup key too)''')
a=text['reasons'].index("macro_rules! end_reason_values {")
text['reasons']=text['reasons'][:a].rstrip()+"\n"
text['reasons']+="\n"+(HERE/'adopt'/'reasons_tests.rs').read_text()
# --- definitions.rs
rep('definitions','''pub trait TimeBound: Sealed {}

impl Sealed for Duration {}
impl TimeBound for Duration {}
impl Sealed for Timestamp {}
impl TimeBound for Timestamp {}''','''pub trait TimeBound: Sealed + crate::sealed::BoundSource {}

impl Sealed for Duration {}
impl TimeBound for Duration {}
impl crate::sealed::BoundSource for Duration {
    fn to_bound(&self) -> crate::registry::Bound {
        crate::registry::Bound::After(*self)
    }
}
impl Sealed for Timestamp {}
impl TimeBound for Timestamp {}
impl crate::sealed::BoundSource for Timestamp {
    fn to_bound(&self) -> crate::registry::Bound {
        crate::registry::Bound::At(*self)
    }
}''')
rep('definitions','''pub struct Deadline {
    every_attempt: bool,
}

impl Deadline {
    /// Only the first attempt must begin by `start_by`.
    pub fn first_attempt_start_by(start_by: impl TimeBound) -> Deadline {
        unimplemented!("API v10 design crate")
    }
    /// Every attempt, retries too, must begin by `start_by`.
    pub fn every_attempt_start_by(start_by: impl TimeBound) -> Deadline {
        unimplemented!("API v10 design crate")
    }
}''','''pub struct Deadline {
    every_attempt: bool,
    start_by: crate::registry::Bound,
}

impl Deadline {
    /// Only the first attempt must begin by `start_by`.
    pub fn first_attempt_start_by(start_by: impl TimeBound) -> Deadline {
        Deadline { every_attempt: false, start_by: start_by.to_bound() }
    }
    /// Every attempt, retries too, must begin by `start_by`.
    pub fn every_attempt_start_by(start_by: impl TimeBound) -> Deadline {
        Deadline { every_attempt: true, start_by: start_by.to_bound() }
    }
    /// Whether every attempt (and not only the first) must begin by the bound.
    pub(crate) fn covers_every_attempt(&self) -> bool {
        self.every_attempt
    }
    /// The time bound that an attempt must begin by.
    pub(crate) fn start_by(&self) -> crate::registry::Bound {
        self.start_by
    }
}''')
rep('definitions','''    pub fn keep(key: impl Into<String>, length: Duration) -> Once {
        unimplemented!("API v10 design crate")
    }
    /// Keeps the key with no end after its run ends.
    pub fn forever(key: impl Into<String>) -> Once {
        unimplemented!("API v10 design crate")
    }''','''    pub fn keep(key: impl Into<String>, length: Duration) -> Once {
        Once { key: key.into(), keep: Some(length) }
    }
    /// Keeps the key with no end after its run ends.
    pub fn forever(key: impl Into<String>) -> Once {
        Once { key: key.into(), keep: None }
    }
    /// The key text.
    pub(crate) fn key(&self) -> &str {
        &self.key
    }
    /// How long the key lasts after its run ends (`None`: forever).
    pub(crate) fn keep_length(&self) -> Option<Duration> {
        self.keep
    }''')
rep('definitions','''impl serde::Serialize for NoError {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        unimplemented!("wire form of this type is not built")
    }
}
impl<'de> serde::Deserialize<'de> for NoError {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        unimplemented!("wire form of this type is not built")
    }''','''impl serde::Serialize for NoError {
    fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        match *self {}
    }
}
impl<'de> serde::Deserialize<'de> for NoError {
    fn deserialize<D: serde::Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom("NoError has no value: a definition that declares no error stores none"))
    }''')
rep('definitions','''    pub const fn forever() -> Retention {
        Retention { kept: RetentionLength::Forever }
    }''','''    pub const fn forever() -> Retention {
        Retention { kept: RetentionLength::Forever }
    }
    /// The whole days of the period; none for forever.
    pub(crate) fn period_days(&self) -> Option<u32> {
        match self.kept {
            RetentionLength::Days(days) => Some(days),
            RetentionLength::Forever => None,
        }
    }''')
# --- client.rs
for n in ['Schedules','Queues','Limits','Feed','Ops']:
    rep('client',f"#[derive(Debug)]\npub struct {n} {{",f"#[derive(Debug, Clone)]\npub struct {n} {{")
text['client']=text['client'].replace("    connection: &'c mut C,\n}","    connection: ConnectionRef<'c, C>,\n}")
text['client']=text['client'].replace("        self.connection\n    }","        self.connection.get()\n    }")
rep('client','''/// The caller's own transaction on the horsies database. An unkeyed send''','''/// The connection of a caller transaction: borrowed from the caller, or owned (a blocking transaction owns the adapter
/// that runs a blocking connection as an async one).
#[derive(Debug)]
pub(crate) enum ConnectionRef<'c, C> {
    Borrowed(&'c mut C),
    Owned(C),
}

impl<C> ConnectionRef<'_, C> {
    pub(crate) fn get(&mut self) -> &mut C {
        match self {
            ConnectionRef::Borrowed(connection) => connection,
            ConnectionRef::Owned(connection) => connection,
        }
    }
}

/// The caller's own transaction on the horsies database. An unkeyed send''')
rep('client','''    /// Wraps the caller's connection to the separate app database `app_database`''','''    /// `transaction` for a connection that the transaction owns (the blocking forms). No I/O.
    pub(crate) fn transaction_owned<'c, C: CallerConnection>(&self, connection: C) -> CallerTransaction<'c, C> {
        unimplemented!("API v10 design crate")
    }
    /// `transaction_in` for a connection that the transaction owns (the blocking forms). No I/O.
    pub(crate) fn transaction_in_owned<'c, C: CallerConnection>(
        &self,
        connection: C,
        app_database: &str,
    ) -> OutboxTransaction<'c, C> {
        unimplemented!("API v10 design crate")
    }
    /// Wraps the caller's connection to the separate app database `app_database`''')
# --- context.rs
# --- runs.rs
block=(HERE/'adopt'/'runs_ids.rs').read_text()
a2=text['runs'].index("macro_rules! opaque_id {")
b2=text['runs'].index("/// A stored value left encoded (a read through a ref made by `of_id`")
text['runs']=text['runs'][:a2]+block+text['runs'][b2:]
text['runs']+="\n"+(HERE/'adopt'/'runs_id_tests.rs').read_text()
text['runs']=text['runs'].replace("code_text!(QuarantineReason);\n","")
for f in FILES: open(CRATE+f+'.rs','w').write(text[f])
print("adopted")
