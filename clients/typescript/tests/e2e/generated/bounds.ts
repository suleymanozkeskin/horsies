// Named bounds of the driver and the generated cases (the same values as the Python bounds.py).

export const MAX_RUNS = 40;
export const MAX_GRAPH_NODES = 8;
export const MAX_WINDOWS = 12;
export const MAX_DURATION_UNITS = 4;
export const MAX_EVENTS = 6;
export const MAX_EVENTS_PER_WINDOW = 3;
export const MAX_FAULTS = 3;
export const MAX_STATEMENTS = 8;
export const MAX_WAIT_MEMBERS = 4;
export const MAX_FANOUT = 12;
export const MAX_ATTEMPTS = 3;
export const MAX_SIGNALS_PER_RUN = 3;
export const RUN_LIMIT_PLACES = 1;
export const GEN_VERSION = 10;

export const TIME_UNIT_SECONDS = 3600;
export const SETTLE_STEP_SECONDS = 90;
export const SETTLE_ZONE_SECONDS = 20 * 60;
export const WINDOW_REAL_SECONDS_MAXIMUM = 5 * 60;

// The outside events of a window are sent this long before its start (the reason is in the Python bounds.py).
export const EVENT_HEADROOM_SECONDS = WINDOW_REAL_SECONDS_MAXIMUM;
export const RUN_TO_IDLE_REAL_SECONDS_MAXIMUM = 30;
export const IDLE_STEPS = 5000;
