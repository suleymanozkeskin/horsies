from dataclasses import dataclass


@dataclass(frozen=True)
class TicketSaleInput:
    event_id: str
    sale_id: str
    buyer_email: str
    seat_section: str
    quantity: int


@dataclass(frozen=True)
class TicketSaleReceipt:
    sale_id: str
    confirmation_code: str


@dataclass(frozen=True)
class ReleaseBatchInput:
    event_id: str
    release_wave_id: str
    seat_codes: tuple[str, ...]


@dataclass(frozen=True)
class ReleaseProgress:
    event_id: str
    release_wave_id: str
    seats_written: int


@dataclass(frozen=True)
class ReleaseBatchSummary:
    event_id: str
    release_wave_id: str
    seats_written: int
    email_batch_id: str


@dataclass(frozen=True)
class ReleaseLeaderSent:
    run_id: str


@dataclass(frozen=True)
class ReleaseLeaderKeyTaken:
    """The key of this release names a run that another request made."""

    run_id: str


@dataclass(frozen=True)
class ReleaseLeaderRefused:
    code: str
    detail: str


@dataclass(frozen=True)
class ReleaseLeaderMaybeSent:
    """The reply was lost on every try: the leader may run. The same call again is safe, because the key names it."""


type ReleaseLeaderStart = (
    ReleaseLeaderSent | ReleaseLeaderKeyTaken | ReleaseLeaderRefused | ReleaseLeaderMaybeSent
)


@dataclass(frozen=True)
class SaleCommittedDeferred:
    sale_id: str
    deferred_token: str


@dataclass(frozen=True)
class SaleTransactionRestart:
    sale_id: str
    cause: str


@dataclass(frozen=True)
class SaleRejected:
    sale_id: str
    code: str
    detail: str


type TxSaleOutcome = SaleCommittedDeferred | SaleTransactionRestart | SaleRejected


@dataclass(frozen=True)
class SaleFound:
    sale_id: str
    run_id: str
    replayed: bool


@dataclass(frozen=True)
class SalePending:
    sale_id: str
    note: str


@dataclass(frozen=True)
class SaleRolledBack:
    sale_id: str


@dataclass(frozen=True)
class SaleCheckFailed:
    sale_id: str
    code: str
    detail: str


type SaleReconcileOutcome = SaleFound | SalePending | SaleRolledBack | SaleCheckFailed


@dataclass(frozen=True)
class CommandRepairedOk:
    """The command, or the repeat of a lost write, is done."""


@dataclass(frozen=True)
class CommandMaybeApplied:
    """The reply of a command was lost on every try. The command may have happened; the same call again is safe."""

    detail: str


@dataclass(frozen=True)
class CommandStillUnknown:
    lost_token: str


@dataclass(frozen=True)
class CommandNotCommittedStartFresh:
    reason: str


@dataclass(frozen=True)
class CommandRepeatRefused:
    code: str
    detail: str


type CommandRepeatOutcome = (
    CommandRepairedOk
    | CommandMaybeApplied
    | CommandStillUnknown
    | CommandNotCommittedStartFresh
    | CommandRepeatRefused
)
