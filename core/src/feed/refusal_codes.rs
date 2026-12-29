//! The codes with which the apply of a held call can refuse it. The list is `events::held_call_codes`.

pub(crate) use crate::events::held_call_codes::{
    all_texts, code_text, refusal_of_text, HeldCallRefusalKind, DEPLOY_CODES, INVALID_CALL_CODES,
    REASON_CODES,
};
