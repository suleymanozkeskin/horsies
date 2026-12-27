"""The end of a body that returned the failed outcome of one of its calls, for the bridge."""

from __future__ import annotations

from perennial._outcome_support import FailedOutcomeReturned
from perennial.core.bridge_dict import BridgeDict
from perennial.core.codec import encode_failed_outcome_error_data
from perennial.core.codec_failures import AboveStoredMaximum


# SAFETY: `result` is the failed outcome that a user body returned, of any outcome class; `encode_failed_outcome_error_data` reads its class before its members.
def returned_outcome_end(result: object, returned: FailedOutcomeReturned) -> BridgeDict:
    """The end of the body that returned `result`, which `returned` names. The core builds the code and the message:
    `FAILED_OUTCOME_RETURNED`, or `RESULT_TOO_LARGE` when the data of `result` is above the size that it stores."""
    names: BridgeDict = {
        'call': returned.call,
        'outcome': returned.outcome_type,
        'reason_code': returned.reason_code,
    }
    data = encode_failed_outcome_error_data(result)
    if data is None:
        return {'kind': 'FAILED_OUTCOME_RETURNED', **names}
    if isinstance(data, AboveStoredMaximum):
        return {'kind': 'RETURNED_CAUSE_ABOVE_STORED_MAXIMUM', **names}
    return {'kind': 'FAILED_OUTCOME_RETURNED', **names, 'error_data': data}
