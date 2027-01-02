"""Named bounds of the generated programs. Each value has its source or says it is generator tuning.

Generator tuning changes the cost of a case and the share of each shape. It changes no verdict, because every case is
judged by the same model and checks. One quantity has one constant: other modules import it from here.
"""

from __future__ import annotations

from typing import Final

# Engine limit: the depth limit of a run tree (core/model/src/core/defaults.rs `WORKFLOW_TREE_DEPTH_MAXIMUM`).
ENGINE_RUN_DEPTH_LIMIT: Final[int] = 32

# Source: design 1.4. The hand-written scenarios reach depth 3 (CMP-02); one level more. The depth-limit chain covers 32.
MAX_RUN_DEPTH: Final[int] = 4

# Source: design 1.4. FLT-07 makes about 27 runs in about 150 engine steps; 40 keeps a case near that cost.
MAX_RUNS: Final[int] = 40

# Generator tuning. The found bugs needed 2 to 3 constructs in one order.
MAX_STATEMENTS: Final[int] = 8

# Generator tuning (engine maximum 10,000).
MAX_GRAPH_NODES: Final[int] = 8

# Generator tuning (engine maximum 10,000).
MAX_WAIT_MEMBERS: Final[int] = 4

# Design 1.4: three rounds under the 4-place limit of `gen_task_fanout`.
MAX_FANOUT: Final[int] = 12

# Design 1.4: one declared error, one loss, one success (the reason of PRICE_ATTEMPTS in the scenarios).
MAX_ATTEMPTS: Final[int] = 3

# Generator tuning: 3 reach delivered, buffered and duplicate; `GenTight` (buffer limit 1) reaches the full buffer with 2.
MAX_SIGNALS_PER_RUN: Final[int] = 3

# Generator tuning; with MAX_WINDOWS it leaves room for events after the last timer.
MAX_DURATION_UNITS: Final[int] = 4

# Source: the drive rounds of FLT-07 (design 1.4).
MAX_WINDOWS: Final[int] = 12

# The last window a timer, a run or an event may use. Derived: windows are numbered from 0.
LAST_WINDOW: Final[int] = MAX_WINDOWS - 1

# Generator tuning: the text of a `Publish` or a `Record` is the path of its statement (unique, short). Nothing in the
# engine bounds it below the value limits; a longer text changes only the cost of a case.
MAX_STATEMENT_TEXT_BYTES: Final[int] = 64

# Generator tuning; 3 events in one window make the concurrent-order cases.
MAX_EVENTS: Final[int] = 6
MAX_EVENTS_PER_WINDOW: Final[int] = 3

# Generator tuning; 2 or 3 faults reach a fault during the recovery of another.
MAX_FAULTS: Final[int] = 3

# Generator tuning: factor 3 over the model's count of work units covers recovery and sequencer steps (design 3.4).
FAULT_STEP_FACTOR: Final[int] = 3

# Source: derived. `Once.keep` of a generated key is `forever` or this many units: one more than the last window, so the key
# never expires inside a case. Expiry of a key inside a case is not modelled.
KEY_KEEP_LONG_UNITS: Final[int] = MAX_WINDOWS + 1

# Source: design 1.2 (`RunLimit(initial_max_open=1)` of `gen_task_refuse` and `gen_task_wait`).
RUN_LIMIT_PLACES: Final[int] = 1

# Source: DEF-24 of the test oracle: a match key has 1 to 255 bytes. R53: a dedup key has at most 255 bytes.
KEY_BYTES_MAXIMUM: Final[int] = 255

# Generator tuning: the depth-limit chain replaces the normal body with this share of seeds (one in N).
DEPTH_CHAIN_ONE_IN: Final[int] = 150

# Generator tuning: a seed picks its run budget between these two values (both inside MAX_RUNS).
RUN_BUDGET_SMALL: Final[int] = 6
RUN_BUDGET_LARGE: Final[int] = MAX_RUNS

# Source of the generator version: bump when a seed gives another text.
GEN_VERSION: Final[int] = 10

# --- The time grid and the driver (design 3.2, 3.3) ---

# Source: design 3.2. The test clock is the server clock plus an offset, so a program duration is a whole number of hours:
# one window is one hour of test time.
TIME_UNIT_SECONDS: Final[int] = 3600

# Source: design 3.2. Above the claim lease (60 s) and the death span (30 s) of the test runtime
# (core/src/test_runtime/engine.rs:66,74) and above the largest fast retry delay (4 s), so recovery and fast retries
# finish inside the zone.
SETTLE_STEP_SECONDS: Final[int] = 90

# Source: design 3.2. Test time after a window start, in which all fast work of the window must end.
SETTLE_ZONE_SECONDS: Final[int] = 20 * 60

# Source: design 3.2 (the grid assert): the real time of one window. A window that takes longer is off the grid.
WINDOW_REAL_SECONDS_MAXIMUM: Final[int] = 5 * 60

# Source: derived. The outside events of a window are sent this long before its start. A wait that ends in window `w` ends at
# the start of `w` plus the real seconds that passed before it opened, and a signal that arrives at or after that moment is
# buffered. The real time of the sends counts toward the window, so the bound of a window is enough. A longer send ends in a
# `clock_behind` grid violation, never in a wrong delivery word.
EVENT_HEADROOM_SECONDS: Final[int] = WINDOW_REAL_SECONDS_MAXIMUM

# Source: design 3.2 (the death span of the test runtime, core/src/test_runtime/engine.rs:74). Real time adds to the engine
# clock: a run to idle that takes this long in real time lets the engine declare a worker dead without a fault. A run to idle
# that took longer left the grid (a harness result), and no check judges its case.
RUN_TO_IDLE_REAL_SECONDS_MAXIMUM: Final[int] = 30

# Source: the step cap of one run to idle in FLT-07 (`scenarios/test_faults.py`, `IDLE_STEPS`): far above the steps of the
# program (about 150). A run that needs more is a harness failure.
IDLE_STEPS: Final[int] = 5_000

# Source: measured. The report of one unknown finding must end inside the landing set shard bound: the measured maximum
# case time is 8.30 s (200 landing cases on the test runtime), so 16 shrink runs take at most 133 s. Raising it spends
# more time per failure; lowering it stops the shrink sooner. It changes no verdict: the report prints the smallest
# case found inside the bound.
REPORT_SHRINK_RUNS_MAXIMUM: Final[int] = 16
