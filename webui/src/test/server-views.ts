// Examples of the JSON of the web routes, with each field and each variant.
// The core test `web::page_contract_tests` writes this file from the views of
// the server; do not edit it. Run that test with PERENNIAL_UPDATE_PAGE_CONTRACT=1
// to write it again. A field or a variant that the page types do not hold is
// an error of the type check in this file.

import type {
  BusiestKeys,
  ChildExits,
  CommandAnswer,
  DataSchedule,
  ErrorBody,
  FeedGroup,
  Fleet,
  Health,
  HistoryEvent,
  LimitLoadAnswer,
  LimitRunsPage,
  Meta,
  NameList,
  Page,
  PausedQueue,
  Quarantine,
  RecentTasks,
  RunLimit,
  RunPage,
  ScheduleFire,
  StepTiming,
  TaskDetail,
  TaskEntry,
  WorkerConfiguration,
  WorkerFactsRead,
  WorkerLoad,
  WorkflowDetail,
  WorkflowEntry,
} from '@/types/api';

export const taskPage = {
  "entries": [
    {
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "retention_class_id": 1,
      "task_name": "send_invoice",
      "queue_name": "default",
      "attempt": 1,
      "worker_id": null,
      "claimed_at": null,
      "began_at": null,
      "error_code": null,
      "origin": "SEND",
      "priority": 50,
      "max_attempts": 3,
      "sent_at": "2026-12-23T04:26:40Z",
      "due_at": "2026-12-23T04:26:40Z",
      "start_by": "2026-12-23T05:26:40Z",
      "state": "WAITING",
      "end_outcome": null,
      "ended_at": null,
      "rerun_of_task_run_id": null
    },
    {
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
      "retention_class_id": 1,
      "task_name": "send_invoice",
      "queue_name": "default",
      "attempt": 3,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:28:00Z",
      "began_at": "2026-12-23T04:28:01Z",
      "error_code": "CARD_DECLINED",
      "origin": "RERUN",
      "priority": 50,
      "max_attempts": 3,
      "sent_at": "2026-12-23T04:26:40Z",
      "due_at": "2026-12-23T04:26:40Z",
      "start_by": null,
      "state": "ENDED",
      "end_outcome": "FAILED",
      "ended_at": "2026-12-23T04:28:10Z",
      "rerun_of_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow"
    }
  ],
  "next_cursor": "next",
  "has_more": true
} satisfies Page<TaskEntry>;

export const runningTask = {
  "run": {
    "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
    "retention_class_id": 1,
    "task_name": "send_invoice",
    "queue_name": "default",
    "run_limit_id": 3,
    "priority": 50,
    "max_attempts": 3,
    "origin": "WORKFLOW_STEP",
    "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "step_seq": 2,
    "started_by": {
      "kind": "WORKFLOW_RUN",
      "run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "step_seq": 2
    },
    "rerun_of_task_run_id": null,
    "rerun_root_task_run_id": null,
    "trace_id": "0190a3c0-0000-7000-8000-00000000005a",
    "sent_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "start_by": "2026-12-23T05:26:40Z",
    "lifecycle": {
      "kind": "live",
      "state": "BEGUN",
      "state_code": "RUNNING",
      "limit_place": "HOLDS_PLACE",
      "attempt": 2,
      "claims": 2,
      "suspect_count": 0,
      "due_at": "2026-12-23T04:27:00Z",
      "arrives_at": "2026-12-23T04:27:00Z",
      "claimed_at": "2026-12-23T04:27:06Z",
      "begun_at": "2026-12-23T04:27:07Z",
      "lease_until": "2026-12-23T04:27:37Z",
      "stop_requested_at": "2026-12-23T04:27:20Z",
      "worker_id": 8,
      "claim_generation": 4
    }
  },
  "attempts": [
    {
      "attempt": 1,
      "status": {
        "kind": "superseded"
      },
      "claims": 1,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:26:50Z",
      "began_at": "2026-12-23T04:26:51Z",
      "ended_at": "2026-12-23T04:26:55Z",
      "retry_due_at": "2026-12-23T04:27:00Z",
      "ended_by": "WORKER",
      "exit_kind": null,
      "exit_value": null,
      "error_code": "TASK_TIMEOUT",
      "error_message": "the attempt passed its timeout of 30 s"
    },
    {
      "attempt": 2,
      "status": {
        "kind": "released_at_drain"
      },
      "claims": 1,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:27:00Z",
      "began_at": "2026-12-23T04:27:01Z",
      "ended_at": "2026-12-23T04:27:05Z",
      "retry_due_at": null,
      "ended_by": null,
      "exit_kind": null,
      "exit_value": null,
      "error_code": null,
      "error_message": null
    },
    {
      "attempt": 2,
      "status": {
        "kind": "live",
        "state": "BEGUN"
      },
      "claims": 2,
      "worker_id": 8,
      "claimed_at": "2026-12-23T04:27:00Z",
      "began_at": "2026-12-23T04:27:01Z",
      "ended_at": null,
      "retry_due_at": null,
      "ended_by": null,
      "exit_kind": null,
      "exit_value": null,
      "error_code": null,
      "error_message": null
    }
  ],
  "output": {
    "kind": "stored",
    "cuts": []
  },
  "published_values": []
} satisfies TaskDetail;

export const failedTask = {
  "run": {
    "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
    "retention_class_id": 1,
    "task_name": "send_invoice",
    "queue_name": null,
    "run_limit_id": null,
    "priority": 50,
    "max_attempts": 3,
    "origin": "RERUN",
    "workflow_run_id": null,
    "step_seq": null,
    "started_by": {
      "kind": "NONE"
    },
    "rerun_of_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
    "rerun_root_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
    "trace_id": null,
    "sent_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "start_by": null,
    "lifecycle": {
      "kind": "ended",
      "outcome": "FAILED",
      "ended_by": "RECOVERY",
      "ended_at": "2026-12-23T04:27:15Z",
      "final_attempt": 3,
      "claims": 3,
      "worker_id": 7,
      "began_at": "2026-12-23T04:27:11Z",
      "exit_kind": "OS_SIGNAL",
      "exit_value": 9,
      "error_code": "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
      "error_message": "the child process ended by signal 9",
      "result": null,
      "error_data": {
        "kind": "erased"
      }
    }
  },
  "attempts": [
    {
      "attempt": 1,
      "status": {
        "kind": "superseded"
      },
      "claims": 1,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:26:50Z",
      "began_at": "2026-12-23T04:26:51Z",
      "ended_at": "2026-12-23T04:26:55Z",
      "retry_due_at": "2026-12-23T04:27:00Z",
      "ended_by": "WORKER",
      "exit_kind": null,
      "exit_value": null,
      "error_code": "TASK_TIMEOUT",
      "error_message": "the attempt passed its timeout of 30 s"
    },
    {
      "attempt": 3,
      "status": {
        "kind": "final",
        "outcome": "FAILED"
      },
      "claims": 1,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:27:10Z",
      "began_at": "2026-12-23T04:27:11Z",
      "ended_at": "2026-12-23T04:27:15Z",
      "retry_due_at": null,
      "ended_by": "RECOVERY",
      "exit_kind": "OS_SIGNAL",
      "exit_value": 9,
      "error_code": "ATTEMPT_CRASHED_ITS_CHILD_PROCESS",
      "error_message": "the child process ended by signal 9"
    }
  ],
  "output": {
    "kind": "stored",
    "cuts": [
      {
        "attempt": 1,
        "last_chunk": 8412
      }
    ]
  },
  "published_values": []
} satisfies TaskDetail;

export const completedTask = {
  "run": {
    "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
    "retention_class_id": 1,
    "task_name": "send_invoice",
    "queue_name": null,
    "run_limit_id": null,
    "priority": 50,
    "max_attempts": 3,
    "origin": "RERUN",
    "workflow_run_id": null,
    "step_seq": null,
    "started_by": {
      "kind": "NONE"
    },
    "rerun_of_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
    "rerun_root_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
    "trace_id": null,
    "sent_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "start_by": null,
    "lifecycle": {
      "kind": "ended",
      "outcome": "COMPLETED",
      "ended_by": "WORKER",
      "ended_at": "2026-12-23T04:26:55Z",
      "final_attempt": 1,
      "claims": 1,
      "worker_id": 7,
      "began_at": "2026-12-23T04:26:51Z",
      "exit_kind": null,
      "exit_value": null,
      "error_code": null,
      "error_message": null,
      "result": {
        "kind": "stored",
        "bytes": 42
      },
      "error_data": null
    }
  },
  "attempts": [
    {
      "attempt": 1,
      "status": {
        "kind": "final",
        "outcome": "COMPLETED"
      },
      "claims": 1,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:26:50Z",
      "began_at": "2026-12-23T04:26:51Z",
      "ended_at": "2026-12-23T04:26:55Z",
      "retry_due_at": null,
      "ended_by": "WORKER",
      "exit_kind": null,
      "exit_value": null,
      "error_code": null,
      "error_message": null
    }
  ],
  "output": {
    "kind": "gone",
    "partition": "perennial_task_run_output_c1_20261223"
  },
  "published_values": [
    {
      "name": "customer",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "erased"
      }
    },
    {
      "name": "report",
      "publish_count": 3,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "too_large_to_show",
        "bytes": 91250
      }
    },
    {
      "name": "score",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "removed"
      }
    },
    {
      "name": "sealed_note",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "unreadable"
      }
    },
    {
      "name": "stage",
      "publish_count": 2,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "shown",
        "json": "{\"stage\":\"review\",\"claim\":9007199254740993}"
      }
    }
  ]
} satisfies TaskDetail;

export const runPage = {
  "entries": [
    {
      "kind": "TASK_RUN",
      "run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "retention_class_id": 1,
      "name": "send_invoice",
      "workflow_version": null,
      "state": "ENDED",
      "sent_at": "2026-12-23T04:26:40Z",
      "end": "COMPLETED",
      "quarantine": null
    },
    {
      "kind": "WORKFLOW_RUN",
      "run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "retention_class_id": 2,
      "name": "claim_flow",
      "workflow_version": 3,
      "state": "QUARANTINED",
      "sent_at": "2026-12-23T04:26:40Z",
      "end": null,
      "quarantine": {
        "quarantine_id": 11,
        "reason": "JOURNAL_MISMATCH",
        "since": "2026-12-23T04:28:40Z"
      }
    }
  ],
  "next_cursor": "next",
  "has_more": true,
  "position": "fp_1"
} satisfies RunPage;

export const limitRunsPage = {
  "entries": [
    {
      "run": {
        "kind": "WORKFLOW_RUN",
        "run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
        "retention_class_id": 2,
        "name": "claim_flow",
        "workflow_version": 3,
        "state": "QUARANTINED",
        "sent_at": "2026-12-23T04:26:40Z",
        "end": null,
        "quarantine": {
          "quarantine_id": 11,
          "reason": "JOURNAL_MISMATCH",
          "since": "2026-12-23T04:28:40Z"
        }
      },
      "key_digest": "0190a3c0-0000-7000-8000-000000000050",
      "standing": {
        "kind": "holds_place",
        "place": 1,
        "taken_at": "2026-12-23T04:26:45Z"
      },
      "line": "limit place held by a quarantined run"
    },
    {
      "run": {
        "kind": "TASK_RUN",
        "run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
        "retention_class_id": 1,
        "name": "send_invoice",
        "workflow_version": null,
        "state": "ENDED",
        "sent_at": "2026-12-23T04:26:40Z",
        "end": "COMPLETED",
        "quarantine": null
      },
      "key_digest": "0190a3c0-0000-7000-8000-000000000050",
      "standing": {
        "kind": "waits_for_place",
        "arrival_seq": 9
      },
      "line": null
    }
  ],
  "next_cursor": null,
  "has_more": false,
  "position": "fp_1"
} satisfies LimitRunsPage;

export const runLimitPage = {
  "entries": [
    {
      "name": "per_customer",
      "max_open": 4,
      "when_full": "WAIT",
      "place_reuse": null,
      "key_field": "customer",
      "keys_in_use": 12,
      "full_keys": 1,
      "held": 4,
      "cooling": 0,
      "waiting": 6,
      "capped": false
    },
    {
      "name": "burst",
      "max_open": 10,
      "when_full": "REFUSE",
      "place_reuse": {
        "seconds": 60.0,
        "counts_from": "TAKE"
      },
      "key_field": null,
      "keys_in_use": 1,
      "full_keys": 0,
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "capped": false
    }
  ],
  "next_cursor": "next",
  "has_more": true
} satisfies Page<RunLimit>;

export const limitKeys = {
  "kind": "KEYS",
  "max_open": 2,
  "as_of": "2026-12-23T04:27:40Z",
  "keys": [
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "SHOWN",
        "value": "acme"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 6,
      "waits_since": "2026-12-23T04:27:10Z"
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "SHOWN",
        "value": 42
      },
      "held": 1,
      "cooling": 1,
      "waiting": 6,
      "waits_since": "2026-12-23T04:27:10Z"
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "WHOLE_LIMIT"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "CREATING_RUN"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "NOT_SHOWN",
        "reason": "NO_RUN_OF_THE_KEY"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "NOT_SHOWN",
        "reason": "INPUT_TOO_LARGE"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "NOT_SHOWN",
        "reason": "INPUT_NOT_READABLE"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    },
    {
      "key_digest": "0190a3c0-0000-7000-8000-000000000001",
      "key": {
        "kind": "NOT_SHOWN",
        "reason": "VALUE_NOT_IN_INPUT"
      },
      "held": 1,
      "cooling": 1,
      "waiting": 0,
      "waits_since": null
    }
  ],
  "more": true
} satisfies BusiestKeys;

export const noLimitKeys = {
  "kind": "NO_KEY_IN_USE"
} satisfies BusiestKeys;

export const limitLoad = {
  "kind": "NEWEST",
  "runs": 5000,
  "oldest_sent_at": "2026-12-23T04:26:40Z",
  "as_of": "2026-12-23T04:28:40Z",
  "limits": [
    {
      "name": "per_customer",
      "runs": 40,
      "workflow_runs": 3,
      "wait": {
        "kind": "MEASURED",
        "p50_ms": 86,
        "p99_ms": 31400
      },
      "points": [
        {
          "at": "2026-12-23T04:26:40Z",
          "held": 3,
          "cooling": 1,
          "waiting": 6,
          "ceiling": 8
        }
      ]
    },
    {
      "name": "burst",
      "runs": 40,
      "workflow_runs": 3,
      "wait": {
        "kind": "NO_CLAIM"
      },
      "points": [
        {
          "at": "2026-12-23T04:26:40Z",
          "held": 3,
          "cooling": 1,
          "waiting": 6,
          "ceiling": 8
        }
      ]
    }
  ]
} satisfies LimitLoadAnswer;

export const noLimitLoad = {
  "kind": "EMPTY"
} satisfies LimitLoadAnswer;

export const schedulePage = {
  "entries": [
    {
      "name": "nightly_report",
      "owner": "CODE",
      "firing_state": "FIRING",
      "pattern": "daily 03:00",
      "timezone": "UTC",
      "catch_up": 1,
      "retention_class_id": 1,
      "next_fire_at": "2026-12-23T06:26:40Z",
      "next_fires": [
        "2026-12-23T06:26:40Z",
        "2026-12-24T06:26:40Z"
      ],
      "last_fire_at": null,
      "last_fire_subject_id": null,
      "paused_at": null,
      "fire_count": 0,
      "skipped_since_fire": 0
    },
    {
      "name": "customer_digest",
      "owner": "DATA",
      "firing_state": "PAUSED",
      "pattern": "daily 04:00",
      "timezone": "Europe/Berlin",
      "catch_up": 1,
      "retention_class_id": 1,
      "next_fire_at": "2026-12-23T06:26:40Z",
      "next_fires": [],
      "last_fire_at": "2026-12-23T04:26:40Z",
      "last_fire_subject_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "paused_at": "2026-12-23T04:27:40Z",
      "fire_count": 12,
      "skipped_since_fire": 1
    }
  ],
  "next_cursor": "next",
  "has_more": true
} satisfies Page<DataSchedule>;

export const recentTasks = {
  "window": {
    "kind": "NEWEST",
    "runs": 5000,
    "full": true,
    "oldest_sent_at": "2026-12-23T04:26:40Z",
    "as_of": "2026-12-23T04:28:40Z"
  },
  "statuses": [
    {
      "status": "WAITS_FOR_PLACE",
      "count": 2
    },
    {
      "status": "COMPLETED",
      "count": 8
    }
  ],
  "errors": [
    {
      "code": "CARD_DECLINED",
      "family": "DECLARED",
      "count": 1
    }
  ],
  "tasks": [
    {
      "name": "send_invoice",
      "counts": [
        {
          "status": "COMPLETED",
          "count": 8
        },
        {
          "status": "FAILED",
          "count": 1
        }
      ]
    }
  ],
  "queues": [
    {
      "name": "default",
      "counts": [
        {
          "status": "COMPLETED",
          "count": 8
        },
        {
          "status": "FAILED",
          "count": 1
        }
      ]
    }
  ],
  "workers": [
    {
      "name": "7",
      "counts": [
        {
          "status": "COMPLETED",
          "count": 8
        },
        {
          "status": "FAILED",
          "count": 1
        }
      ]
    }
  ],
  "ends": [
    {
      "from": "2026-12-23T04:26:40Z",
      "completed": 8,
      "failed": 1,
      "cancelled": 0,
      "deadline_passed": 0
    }
  ],
  "matching": 11,
  "entries": [
    {
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
      "retention_class_id": 1,
      "task_name": "send_invoice",
      "queue_name": "default",
      "attempt": 3,
      "worker_id": 7,
      "claimed_at": "2026-12-23T04:28:00Z",
      "began_at": "2026-12-23T04:28:01Z",
      "error_code": "CARD_DECLINED",
      "origin": "RERUN",
      "priority": 50,
      "max_attempts": 3,
      "sent_at": "2026-12-23T04:26:40Z",
      "due_at": "2026-12-23T04:26:40Z",
      "start_by": null,
      "state": "ENDED",
      "end_outcome": "FAILED",
      "ended_at": "2026-12-23T04:28:10Z",
      "rerun_of_task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow"
    }
  ]
} satisfies RecentTasks;

export const noRecentTasks = {
  "window": {
    "kind": "EMPTY"
  },
  "statuses": [],
  "errors": [],
  "tasks": [],
  "queues": [],
  "workers": [],
  "ends": [],
  "matching": 0,
  "entries": []
} satisfies RecentTasks;

export const scheduleFires = {
  "entries": [
    {
      "kind": "FIRED",
      "fire_time": "2026-12-23T04:26:40Z",
      "run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "target_name": "nightly_report",
      "fired_by": "SCHEDULER",
      "run": {
        "kind": "OPEN",
        "state": "RUNNING"
      },
      "skipped_before": 0
    },
    {
      "kind": "FIRED",
      "fire_time": "2026-12-23T04:26:40Z",
      "run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAC5ytQOg",
      "target_name": "nightly_report",
      "fired_by": "SCHEDULER",
      "run": {
        "kind": "ENDED",
        "end_kind": "FAILED",
        "ended_at": "2026-12-23T04:26:49Z"
      },
      "skipped_before": 0
    },
    {
      "kind": "REFUSED",
      "fire_time": "2026-12-23T04:26:40Z",
      "cause": "RUN_LIMIT_FULL",
      "skipped_before": 2
    }
  ],
  "next_cursor": "next",
  "has_more": true
} satisfies Page<ScheduleFire>;

export const workflowPage = {
  "entries": [
    {
      "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "retention_class_id": 2,
      "workflow_name": "claim_flow",
      "version": 3,
      "form": "DURABLE_FUNCTION",
      "origin": "CALLER_START",
      "depth": 0,
      "state": "QUARANTINED",
      "state_code": "QUARANTINED",
      "end_kind": null,
      "limit_place": "HOLDS_PLACE",
      "build_stage": null,
      "started_at": "2026-12-23T04:26:40Z",
      "due_at": "2026-12-23T04:26:40Z",
      "deadline": "2026-12-23T05:26:40Z",
      "ended_at": null
    },
    {
      "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAANupbxBQ",
      "retention_class_id": 2,
      "workflow_name": "order_graph",
      "version": 3,
      "form": "GRAPH",
      "origin": "CALLER_START",
      "depth": 0,
      "state": "COMPLETED",
      "state_code": "ENDED",
      "end_kind": "COMPLETED",
      "limit_place": "NO_RUN_LIMIT",
      "build_stage": "BUILT",
      "started_at": "2026-12-23T04:26:40Z",
      "due_at": "2026-12-23T04:26:40Z",
      "deadline": null,
      "ended_at": "2026-12-23T04:27:20Z"
    }
  ],
  "next_cursor": null,
  "has_more": false
} satisfies Page<WorkflowEntry>;

export const quarantinedDurableRun = {
  "run": {
    "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "root_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "parent_workflow_run_id": null,
    "parent_step_seq": null,
    "retention_class_id": 2,
    "workflow_name": "claim_flow",
    "version": 3,
    "form": "DURABLE_FUNCTION",
    "origin": "CALLER_START",
    "started_by": {
      "kind": "APP"
    },
    "idempotency_key": "claim-R7",
    "idempotency_key_erased": false,
    "depth": 0,
    "state": "QUARANTINED",
    "state_code": "QUARANTINED",
    "allowed_commands": [
      "UNBLOCK",
      "FAIL",
      "CANCEL"
    ],
    "end_kind": null,
    "limit_place": "HOLDS_PLACE",
    "build_stage": null,
    "segment": 1,
    "open_steps": 1,
    "failed_steps": 1,
    "pause_reason": null,
    "quarantine_reason": "JOURNAL_MISMATCH",
    "quarantine_detail": "step 2: the record has the task step \"assess_claim\", and the code now has the task step \"review_claim\"",
    "quarantine_step_seq": 2,
    "quarantine_code_now": {
      "does": "MAKES_CALL",
      "kind": "QUEUED_TASK",
      "name": "review_claim",
      "version": null,
      "stopped_steps": [],
      "stopped_step_count": 0
    },
    "quarantine_id": 11,
    "quarantined_at": "2026-12-23T04:28:40Z",
    "wait_summary": null,
    "limit_place_warning": "limit place held by a quarantined run",
    "segment_fill_warning": {
      "segment": 1,
      "steps_used": 5,
      "step_limit": 6
    },
    "intended_end": null,
    "running_steps": null,
    "pending_version_id": null,
    "run_limit_id": 3,
    "trace_id": "0190a3c0-0000-7000-8000-00000000005a",
    "started_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "ended_at": null,
    "deadline": "2026-12-23T05:26:40Z",
    "end_window_ends_at": null,
    "wake_up": null,
    "wake_up_counters": {
      "generation": 4,
      "crash_count": 1,
      "suspect_count": 0,
      "worker_id": 8,
      "began_at": "2026-12-23T04:28:39Z"
    },
    "result": null,
    "failure": null
  },
  "steps": [
    {
      "step_seq": 1,
      "node_id": null,
      "kind": "QUEUED_TASK",
      "state": "SUCCEEDED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": "2026-12-23T04:26:41Z",
      "ended_at": "2026-12-23T04:26:42Z",
      "recorded_at": "2026-12-23T04:26:41Z",
      "remaining_dependencies": null,
      "error_code": null
    },
    {
      "step_seq": 2,
      "node_id": null,
      "kind": "QUEUED_TASK",
      "state": "FAILED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": "2026-12-23T04:26:42Z",
      "ended_at": "2026-12-23T04:26:43Z",
      "recorded_at": "2026-12-23T04:26:42Z",
      "remaining_dependencies": null,
      "error_code": "CLAIM_REJECTED"
    },
    {
      "step_seq": 3,
      "node_id": null,
      "kind": "SLEEP",
      "state": "SUCCEEDED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": "2026-12-23T04:26:44Z",
      "started_at": "2026-12-23T04:26:43Z",
      "ended_at": "2026-12-23T04:26:44Z",
      "recorded_at": "2026-12-23T04:26:43Z",
      "remaining_dependencies": null,
      "error_code": null
    },
    {
      "step_seq": 4,
      "node_id": null,
      "kind": "CHILD_WORKFLOW",
      "state": "CANCELLED",
      "name": "ship_order",
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "OLDER_THAN_LISTED"
      },
      "wait_members": [],
      "child": {
        "state": "CANCELLED",
        "open_steps": 0,
        "ended_steps": 6,
        "failed_steps": 1
      },
      "task_run_id": null,
      "child_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAMM5JmjA",
      "due_at": null,
      "started_at": "2026-12-23T04:26:44Z",
      "ended_at": "2026-12-23T04:26:45Z",
      "recorded_at": "2026-12-23T04:26:44Z",
      "remaining_dependencies": null,
      "error_code": null
    },
    {
      "step_seq": 5,
      "node_id": null,
      "kind": "WAIT_FOR_FIRST",
      "state": "STARTED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "RUNNING"
      },
      "wait_members": [
        2,
        4
      ],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": "2026-12-23T05:16:40Z",
      "started_at": "2026-12-23T04:26:45Z",
      "ended_at": null,
      "recorded_at": "2026-12-23T04:26:45Z",
      "remaining_dependencies": null,
      "error_code": null
    },
    {
      "step_seq": 6,
      "node_id": null,
      "kind": "PUBLISHED_VALUE",
      "state": "SUCCEEDED",
      "name": null,
      "published_name": "stage",
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": "2026-12-23T04:26:46Z",
      "ended_at": "2026-12-23T04:26:47Z",
      "recorded_at": "2026-12-23T04:26:46Z",
      "remaining_dependencies": null,
      "error_code": null
    }
  ],
  "steps_truncated": false,
  "graph": null,
  "open_waits": [
    {
      "step_seq": 5,
      "kind": "WAIT_FOR_FIRST",
      "signal_names": [
        "approval",
        "perennial.end_request"
      ],
      "due_at": "2026-12-23T05:16:40Z"
    }
  ],
  "signals": [
    {
      "name": "note",
      "arrived_at": "2026-12-23T04:27:50Z",
      "delivery": "BUFFERED",
      "consumed_by_step_seq": null
    }
  ],
  "signals_truncated": false,
  "published_values": [
    {
      "name": "customer",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "erased"
      }
    },
    {
      "name": "report",
      "publish_count": 3,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "too_large_to_show",
        "bytes": 91250
      }
    },
    {
      "name": "score",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "removed"
      }
    },
    {
      "name": "sealed_note",
      "publish_count": 1,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "unreadable"
      }
    },
    {
      "name": "stage",
      "publish_count": 2,
      "published_at": "2026-12-23T04:26:52Z",
      "value": {
        "kind": "shown",
        "json": "{\"stage\":\"review\",\"claim\":9007199254740993}"
      }
    }
  ],
  "end_hooks": [
    {
      "hook_index": 1,
      "run_kind": "TASK_RUN",
      "target_name": "notify_owner",
      "workflow_version": null,
      "outcome": {
        "kind": "starts_at_the_end"
      }
    }
  ],
  "wake_ups": [
    {
      "generation": 1,
      "began_at": "2026-12-23T04:27:10Z",
      "ended_at": "2026-12-23T04:27:10.012400Z",
      "worker_id": 7,
      "steps_recorded": 4,
      "ended_how": "SUSPENDED",
      "exit_kind": null,
      "exit_value": null
    },
    {
      "generation": 2,
      "began_at": "2026-12-23T04:27:40Z",
      "ended_at": "2026-12-23T04:27:40.000812Z",
      "worker_id": 7,
      "steps_recorded": 1,
      "ended_how": "SUSPENDED",
      "exit_kind": null,
      "exit_value": null
    },
    {
      "generation": 3,
      "began_at": "2026-12-23T04:28:10Z",
      "ended_at": "2026-12-23T04:28:14.820000Z",
      "worker_id": 7,
      "steps_recorded": 0,
      "ended_how": "CRASHED_ALONE_IN_FRESH_CHILD_PROCESS",
      "exit_kind": "OS_SIGNAL",
      "exit_value": 9
    },
    {
      "generation": 4,
      "began_at": "2026-12-23T04:28:40Z",
      "ended_at": "2026-12-23T04:28:40.048200Z",
      "worker_id": 8,
      "steps_recorded": 0,
      "ended_how": "QUARANTINED_WORKFLOW_RUN",
      "exit_kind": null,
      "exit_value": null
    }
  ],
  "wake_ups_truncated": false
} satisfies WorkflowDetail;

export const waitingGraphRun = {
  "run": {
    "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAALC3wXCw",
    "root_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "parent_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "parent_step_seq": 4,
    "retention_class_id": 2,
    "workflow_name": "order_graph",
    "version": 1,
    "form": "GRAPH",
    "origin": "CHILD_START",
    "started_by": {
      "kind": "APP"
    },
    "idempotency_key": null,
    "idempotency_key_erased": false,
    "depth": 1,
    "state": "ACTIVE",
    "state_code": "ACTIVE",
    "allowed_commands": [
      "PAUSE",
      "CANCEL"
    ],
    "end_kind": null,
    "limit_place": "NO_RUN_LIMIT",
    "build_stage": "BUILT",
    "segment": null,
    "open_steps": 4,
    "failed_steps": 0,
    "pause_reason": null,
    "quarantine_reason": null,
    "quarantine_detail": null,
    "quarantine_step_seq": null,
    "quarantine_code_now": null,
    "quarantine_id": null,
    "quarantined_at": null,
    "wait_summary": "waiting on a quarantined child run wr_AQIBkKPAAABwAIAAAAAAAAAMM5JmjA",
    "limit_place_warning": null,
    "segment_fill_warning": null,
    "intended_end": null,
    "running_steps": null,
    "pending_version_id": null,
    "run_limit_id": null,
    "trace_id": null,
    "started_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "ended_at": null,
    "deadline": "2026-12-23T04:41:40Z",
    "end_window_ends_at": null,
    "wake_up": {
      "queue_state": "CLAIMED",
      "due_at": "2026-12-23T04:27:40Z",
      "claimed_at": "2026-12-23T04:27:41Z",
      "claim_generation": 5,
      "worker_id": 7,
      "priority": 50
    },
    "wake_up_counters": {
      "generation": null,
      "crash_count": 0,
      "suspect_count": 0,
      "worker_id": null,
      "began_at": null
    },
    "result": null,
    "failure": null
  },
  "steps": [
    {
      "step_seq": 1,
      "node_id": "approval",
      "kind": "SIGNAL_WAIT",
      "state": "STARTED",
      "name": null,
      "published_name": null,
      "segment": null,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": "2026-12-23T04:36:40Z",
      "started_at": "2026-12-23T04:26:41Z",
      "ended_at": null,
      "recorded_at": "2026-12-23T04:26:41Z",
      "remaining_dependencies": 0,
      "error_code": null
    },
    {
      "step_seq": 2,
      "node_id": "nap",
      "kind": "SLEEP",
      "state": "SUCCEEDED",
      "name": null,
      "published_name": null,
      "segment": null,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": "2026-12-23T04:28:10Z",
      "started_at": "2026-12-23T04:26:42Z",
      "ended_at": "2026-12-23T04:28:10Z",
      "recorded_at": "2026-12-23T04:26:42Z",
      "remaining_dependencies": 0,
      "error_code": null
    },
    {
      "step_seq": 3,
      "node_id": "charge",
      "kind": "QUEUED_TASK",
      "state": "PENDING",
      "name": null,
      "published_name": null,
      "segment": null,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": null,
      "ended_at": null,
      "recorded_at": "2026-12-23T04:26:43Z",
      "remaining_dependencies": 1,
      "error_code": null
    },
    {
      "step_seq": 4,
      "node_id": "ship",
      "kind": "CHILD_WORKFLOW",
      "state": "STARTED",
      "name": null,
      "published_name": null,
      "segment": null,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAMM5JmjA",
      "due_at": null,
      "started_at": "2026-12-23T04:26:44Z",
      "ended_at": null,
      "recorded_at": "2026-12-23T04:26:44Z",
      "remaining_dependencies": 0,
      "error_code": null
    },
    {
      "step_seq": 5,
      "node_id": "both",
      "kind": "JOIN",
      "state": "PENDING",
      "name": null,
      "published_name": null,
      "segment": null,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": null,
      "ended_at": null,
      "recorded_at": "2026-12-23T04:26:45Z",
      "remaining_dependencies": 2,
      "error_code": null
    }
  ],
  "steps_truncated": false,
  "graph": [
    {
      "step_seq": 1,
      "node_id": "approval",
      "kind": "SIGNAL_WAIT",
      "depends_on": []
    },
    {
      "step_seq": 2,
      "node_id": "nap",
      "kind": "SLEEP",
      "depends_on": []
    },
    {
      "step_seq": 3,
      "node_id": "charge",
      "kind": "TASK",
      "depends_on": [
        {
          "from_step_seq": 1,
          "allow_failure": false
        }
      ]
    },
    {
      "step_seq": 4,
      "node_id": "ship",
      "kind": "CHILD_WORKFLOW",
      "depends_on": [
        {
          "from_step_seq": 2,
          "allow_failure": false
        }
      ]
    },
    {
      "step_seq": 5,
      "node_id": "both",
      "kind": "JOIN",
      "depends_on": [
        {
          "from_step_seq": 3,
          "allow_failure": true
        },
        {
          "from_step_seq": 4,
          "allow_failure": false
        }
      ]
    }
  ],
  "open_waits": [
    {
      "step_seq": 1,
      "kind": "SIGNAL_WAIT",
      "signal_names": [
        "approval"
      ],
      "due_at": "2026-12-23T04:36:40Z"
    }
  ],
  "signals": [],
  "signals_truncated": false,
  "published_values": [],
  "end_hooks": [],
  "wake_ups": [
    {
      "generation": 1,
      "began_at": "2026-12-23T04:27:10Z",
      "ended_at": "2026-12-23T04:27:10.003100Z",
      "worker_id": 7,
      "steps_recorded": 0,
      "ended_how": "RE_ARMED",
      "exit_kind": null,
      "exit_value": null
    }
  ],
  "wake_ups_truncated": false
} satisfies WorkflowDetail;

export const failedRun = {
  "run": {
    "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "root_workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
    "parent_workflow_run_id": null,
    "parent_step_seq": null,
    "retention_class_id": 2,
    "workflow_name": "claim_flow",
    "version": 3,
    "form": "DURABLE_FUNCTION",
    "origin": "CALLER_START",
    "started_by": {
      "kind": "APP"
    },
    "idempotency_key": null,
    "idempotency_key_erased": true,
    "depth": 0,
    "state": "FAILED",
    "state_code": "ENDED",
    "allowed_commands": [],
    "end_kind": "FAILED",
    "limit_place": "PLACE_RELEASED",
    "build_stage": null,
    "segment": 3,
    "open_steps": 0,
    "failed_steps": 1,
    "pause_reason": "OPERATOR",
    "quarantine_reason": null,
    "quarantine_detail": null,
    "quarantine_step_seq": null,
    "quarantine_code_now": null,
    "quarantine_id": null,
    "quarantined_at": null,
    "wait_summary": null,
    "limit_place_warning": null,
    "segment_fill_warning": null,
    "intended_end": "FAILED",
    "running_steps": "LET_RUNNING_STEPS_FINISH",
    "pending_version_id": 9,
    "run_limit_id": null,
    "trace_id": null,
    "started_at": "2026-12-23T04:26:40Z",
    "due_at": "2026-12-23T04:26:40Z",
    "ended_at": "2026-12-23T04:31:40Z",
    "deadline": null,
    "end_window_ends_at": "2026-12-23T04:33:20Z",
    "wake_up": null,
    "wake_up_counters": {
      "generation": null,
      "crash_count": 0,
      "suspect_count": 0,
      "worker_id": null,
      "began_at": null
    },
    "result": {
      "kind": "stored",
      "bytes": 7
    },
    "failure": {
      "code": "CLAIM_REJECTED",
      "message": "the claim has no receipt",
      "data": {
        "kind": "stored",
        "bytes": 31
      }
    }
  },
  "steps": [
    {
      "step_seq": 41,
      "node_id": null,
      "kind": "WAIT_FOR_FIRST",
      "state": "SUCCEEDED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": null,
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": "2026-12-23T04:27:21Z",
      "ended_at": "2026-12-23T04:27:22Z",
      "recorded_at": "2026-12-23T04:27:21Z",
      "remaining_dependencies": null,
      "error_code": null
    },
    {
      "step_seq": 42,
      "node_id": null,
      "kind": "QUEUED_TASK",
      "state": "FAILED",
      "name": null,
      "published_name": null,
      "segment": 1,
      "turn": {
        "kind": "ENDED",
        "generation": 1
      },
      "wait_members": [],
      "child": null,
      "task_run_id": "tr_AQEBkKPAAABwAIAAAAAAAAACsQtWjg",
      "child_workflow_run_id": null,
      "due_at": null,
      "started_at": "2026-12-23T04:27:22Z",
      "ended_at": "2026-12-23T04:27:23Z",
      "recorded_at": "2026-12-23T04:27:22Z",
      "remaining_dependencies": null,
      "error_code": "CLAIM_REJECTED"
    }
  ],
  "steps_truncated": true,
  "graph": null,
  "open_waits": [],
  "signals": [
    {
      "name": "receipt",
      "arrived_at": "2026-12-23T04:27:00Z",
      "delivery": "DELIVERED",
      "consumed_by_step_seq": 41
    },
    {
      "name": "note",
      "arrived_at": "2026-12-23T04:27:50Z",
      "delivery": "BUFFERED",
      "consumed_by_step_seq": null
    }
  ],
  "signals_truncated": true,
  "published_values": [],
  "end_hooks": [
    {
      "hook_index": 1,
      "run_kind": "TASK_RUN",
      "target_name": "notify_owner",
      "workflow_version": null,
      "outcome": {
        "kind": "started",
        "run_id": "tr_AQEBkKPAAABwAIAAAAAAAAAUcvuzOQ"
      }
    },
    {
      "hook_index": 2,
      "run_kind": "WORKFLOW_RUN",
      "target_name": "archive_claim",
      "workflow_version": 4,
      "outcome": {
        "kind": "not_started",
        "cause": "RUN_LIMIT_FULL"
      }
    },
    {
      "hook_index": 3,
      "run_kind": "TASK_RUN",
      "target_name": "notify_owner",
      "workflow_version": null,
      "outcome": {
        "kind": "not_recorded"
      }
    }
  ],
  "wake_ups": [
    {
      "generation": 1,
      "began_at": "2026-12-23T04:27:10Z",
      "ended_at": "2026-12-23T04:27:10.009000Z",
      "worker_id": 7,
      "steps_recorded": 0,
      "ended_how": "WORKFLOW_RUN_ENDED",
      "exit_kind": null,
      "exit_value": null
    }
  ],
  "wake_ups_truncated": true
} satisfies WorkflowDetail;

export const quarantinePage = {
  "entries": [
    {
      "workflow_run_id": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "retention_class_id": 2,
      "workflow_name": "claim_flow",
      "version": 3,
      "state": "QUARANTINED",
      "reason": "JOURNAL_MISMATCH",
      "quarantine_id": 11,
      "since": "2026-12-23T04:28:40Z",
      "started_at": "2026-12-23T04:26:40Z",
      "detail": "step 2: the record has the task step \"assess_claim\", and the code now has the task step \"review_claim\""
    }
  ],
  "next_cursor": null,
  "has_more": false
} satisfies Page<Quarantine>;

export const stepTiming = {
  "steps": [
    {
      "step_seq": 1,
      "attempts": [
        {
          "attempt": 1,
          "due_at": "2026-12-23T04:26:40Z",
          "claimed_at": "2026-12-23T04:26:41Z",
          "began_at": "2026-12-23T04:26:42Z",
          "worker_id": 7,
          "end": {
            "kind": "RETRIED",
            "ended_at": "2026-12-23T04:26:45Z",
            "error_code": "TIMEOUT"
          }
        },
        {
          "attempt": 2,
          "due_at": "2026-12-23T04:26:50Z",
          "claimed_at": "2026-12-23T04:26:51Z",
          "began_at": "2026-12-23T04:26:52Z",
          "worker_id": 7,
          "end": {
            "kind": "OPEN"
          }
        }
      ]
    },
    {
      "step_seq": 2,
      "attempts": [
        {
          "attempt": 1,
          "due_at": "2026-12-23T04:26:44Z",
          "claimed_at": "2026-12-23T04:26:45Z",
          "began_at": "2026-12-23T04:26:46Z",
          "worker_id": 7,
          "end": {
            "kind": "FINAL",
            "ended_at": "2026-12-23T04:26:49Z",
            "outcome": "FAILED",
            "error_code": "CLAIM_REJECTED"
          }
        }
      ]
    }
  ],
  "attempts_truncated": false
} satisfies StepTiming;

export const runHistory = {
  "entries": [
    {
      "at": "2026-12-23T04:26:49Z",
      "event": {
        "type": "WakeUpEnded",
        "run": "0190a3c0-0000-7000-8000-000000000001",
        "generation": 4,
        "began_at": "2026-12-23T04:26:48Z",
        "ended_at": "2026-12-23T04:26:49Z",
        "worker_id": 7,
        "steps_recorded": 2,
        "ended_how": "SUSPENDED",
        "exit_kind": {
          "type": "Absent"
        },
        "exit_value": {
          "type": "Absent"
        }
      }
    }
  ],
  "next_cursor": null,
  "has_more": false
} satisfies Page<HistoryEvent>;

export const actingMeta = {
  "perennial_version": "0.9.0",
  "base_path": "/monitoring",
  "actions": "ENABLED",
  "can_act": true,
  "schema": {
    "state": "MATCH",
    "version": 1,
    "expected_version": 1
  },
  "actions_disabled_reason": null,
  "trace_link_template": "https://traces.example/{trace_id}",
  "commands": [
    "cancel_task",
    "drain_worker"
  ]
} satisfies Meta;

export const metaWithoutSchema = {
  "perennial_version": "0.9.0",
  "base_path": "/",
  "actions": "DISABLED",
  "can_act": false,
  "schema": {
    "state": "ABSENT",
    "version": null,
    "expected_version": 1
  },
  "actions_disabled_reason": "SCHEMA_INCOMPATIBLE",
  "trace_link_template": null,
  "commands": []
} satisfies Meta;

export const health = {
  "checks": [
    {
      "name": "SCHEMA",
      "status": "PASSING",
      "detail": "the schema is at version 1"
    },
    {
      "name": "FEED_READER_LAG",
      "status": "FAILING",
      "detail": "reader audit is 900 positions behind"
    }
  ],
  "refused_held_calls": {
    "window_seconds": 86400.0,
    "by_code": [
      {
        "kind": "REASON",
        "code": "RUN_LIMIT_FULL",
        "calls": 12
      },
      {
        "kind": "INVALID_CALL",
        "code": "INPUT_REFUSED",
        "calls": 4
      },
      {
        "kind": "DEPLOY",
        "code": "TASK_NOT_REGISTERED",
        "calls": 1
      }
    ]
  }
} satisfies Health;

export const fleetNow = {
  "age_ms": 900,
  "queues": [
    "default",
    "reports"
  ],
  "waiting_tasks": {
    "kind": "READ",
    "value": [
      {
        "queue": "default",
        "execution": "SHARED_ASYNC",
        "count": 100000,
        "capped": true
      }
    ]
  },
  "later_tasks": {
    "kind": "READ",
    "value": [
      {
        "queue": "default",
        "execution": "SHARED_ASYNC",
        "count": 2,
        "capped": false
      }
    ]
  },
  "held_tasks": {
    "kind": "READ",
    "value": [
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "NOT_CLAIMABLE_YET",
        "count": 3
      },
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "WAITS_FOR_LIMIT_PLACE",
        "count": 3
      },
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "WAITS_FOR_WORKFLOW_RUN",
        "count": 3
      },
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "CLAIMED",
        "count": 3
      },
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "RUNNING",
        "count": 3
      },
      {
        "queue": "default",
        "execution": "ISOLATED",
        "state": "CANCELLING",
        "count": 3
      }
    ]
  },
  "oldest_tasks": {
    "kind": "FAILED"
  },
  "wake_ups": {
    "kind": "READ",
    "value": {
      "waiting": [
        {
          "queue": "default",
          "execution": "SHARED_ASYNC",
          "count": 100000,
          "capped": true
        }
      ],
      "oldest": [
        {
          "queue": "default",
          "execution": "SHARED_ASYNC",
          "age_ms": 4200
        }
      ],
      "held": [
        {
          "queue": "default",
          "execution": "SHARED_ASYNC",
          "count": 1
        }
      ],
      "waits_for_limit_place": [
        {
          "queue": "default",
          "execution": "SHARED_ASYNC",
          "count": 3
        }
      ]
    }
  },
  "caps": {
    "kind": "READ",
    "value": {
      "queues": [
        {
          "queue": "default",
          "cap": {
            "limit": 12,
            "in_use": 11
          }
        }
      ],
      "cluster": {
        "limit": 40,
        "in_use": 14
      }
    }
  },
  "busy_seats": {
    "kind": "READ",
    "value": [
      {
        "worker_id": 7,
        "execution": "SHARED_ASYNC",
        "busy": 2
      }
    ]
  },
  "open_workflow_runs": {
    "kind": "READ",
    "value": [
      {
        "name": "ACTIVE",
        "count": 12
      },
      {
        "name": "QUARANTINED_WHILE_PAUSED",
        "count": 1
      }
    ]
  },
  "open_waits": {
    "kind": "READ",
    "value": [
      {
        "name": "SLEEP",
        "count": 4
      }
    ]
  },
  "coverage": {
    "kind": "READ",
    "value": {
      "checked_at": "2026-12-23T04:28:40Z",
      "live_workers": 2,
      "classes": [
        {
          "queue": "default",
          "execution": "SHARED_ASYNC",
          "coverage": {
            "kind": "served",
            "workers": 2,
            "capacity": 16
          }
        },
        {
          "queue": "mail",
          "execution": "SHARED_ASYNC",
          "coverage": {
            "kind": "no_capacity",
            "workers": 1
          }
        },
        {
          "queue": "reports",
          "execution": "SHARED_ASYNC",
          "coverage": {
            "kind": "unserved"
          }
        }
      ]
    }
  },
  "paused_queues": [
    {
      "queue_name": "reports",
      "paused_at": "2026-12-23T04:27:40Z"
    }
  ],
  "due_history": {
    "window_ms": 900000,
    "interval_ms": 15000,
    "points": [
      {
        "age_ms": 75900,
        "due": {
          "waits_for_seat": 0,
          "waits_for_cap": 0,
          "past_limit": false
        }
      },
      {
        "age_ms": 60900,
        "due": {
          "waits_for_seat": 4,
          "waits_for_cap": 0,
          "past_limit": false
        }
      },
      {
        "age_ms": 45900,
        "due": null
      },
      {
        "age_ms": 30900,
        "due": {
          "waits_for_seat": 6,
          "waits_for_cap": 14,
          "past_limit": false
        }
      },
      {
        "age_ms": 15900,
        "due": {
          "waits_for_seat": 1,
          "waits_for_cap": 100001,
          "past_limit": true
        }
      }
    ]
  }
} satisfies Fleet;

export const childExits = {
  "groups": [
    {
      "worker_id": 7,
      "exit_kind": "OS_SIGNAL",
      "latest_exit_value": 9,
      "incidents": 3,
      "latest_at": "2026-12-23T04:27:40Z"
    },
    {
      "worker_id": 7,
      "exit_kind": "NOT_SEEN",
      "latest_exit_value": null,
      "incidents": 3,
      "latest_at": "2026-12-23T04:27:40Z"
    }
  ]
} satisfies ChildExits;

export const names = {
  "names": [
    "send_invoice"
  ],
  "truncated": false
} satisfies NameList;

export const workerFacts = {
  "workers": [
    {
      "worker_id": 7,
      "started_at": "2026-12-23T04:26:40Z",
      "last_beat_at": "2026-12-23T04:28:38Z",
      "liveness": {
        "kind": "live"
      },
      "start": {
        "death_span_ms": 185000,
        "claim_lease_ms": 60000,
        "profile": {
          "beat_interval_ms": 30000,
          "self_stop_after_ms": 120000,
          "drain_timeout_ms": 300000,
          "claims_past_seats": 0,
          "connections": 10,
          "isolated": {
            "children": 2,
            "seats_per_child": 1,
            "connections_per_child": 2,
            "replaced_after_tasks": 100,
            "replaced_above_bytes": null
          },
          "shared_async": {
            "children": 2,
            "seats_per_child": 20,
            "connections_per_child": 20,
            "replaced_after_tasks": null,
            "replaced_above_bytes": 536870912
          },
          "shared_thread": null,
          "turns": {
            "linger_ms": 2000,
            "time_slice_ms": 10000,
            "time_limit_ms": 60000,
            "crash_limit": 3
          }
        }
      },
      "snapshot": {
        "snapshot_at": "2026-12-23T04:28:35Z",
        "hostname": "host-a",
        "pid": 4242,
        "memory_bytes": 1000000,
        "children_memory_bytes": null,
        "cpu_millicores": 250,
        "children_cpu_millicores": 1500,
        "attempts_running": 3,
        "attempts_claimed": 1,
        "wake_ups_running": 1,
        "seats": {
          "isolated": 2,
          "shared_async": 4,
          "shared_thread": 1,
          "down": 1
        },
        "telemetry": "SERVING",
        "profile_name": "mixed",
        "queues": [
          "default",
          "bulk"
        ],
        "child_process_count": 4,
        "children": [
          {
            "pid": 9001,
            "execution": "SHARED_ASYNC",
            "state": "SERVING",
            "occupants": 1,
            "stuck": 0,
            "drain": {
              "kind": "no_drain_clock"
            }
          },
          {
            "pid": 9002,
            "execution": "SHARED_THREAD",
            "state": "CLOSING",
            "occupants": 1,
            "stuck": 0,
            "drain": {
              "kind": "no_drain_clock"
            }
          },
          {
            "pid": 9003,
            "execution": "SHARED_ASYNC",
            "state": "DRAINING",
            "occupants": 1,
            "stuck": 1,
            "drain": {
              "kind": "running",
              "started_at": "2026-12-23T04:28:20Z",
              "deadline": "2026-12-23T04:28:50Z"
            }
          },
          {
            "pid": 9004,
            "execution": "ISOLATED",
            "state": "KILLED",
            "occupants": 1,
            "stuck": 0,
            "drain": {
              "kind": "no_drain_clock"
            }
          }
        ],
        "tasks_without_body": [
          "old_task"
        ],
        "tasks_without_body_count": 1,
        "app_databases_without_listen": [
          {
            "name": "billing",
            "since": "2026-12-23T04:24:40Z"
          },
          {
            "name": "crm",
            "since": "2026-12-23T04:26:40Z"
          }
        ]
      }
    },
    {
      "worker_id": 8,
      "started_at": "2026-12-23T04:26:40Z",
      "last_beat_at": "2026-12-23T04:28:38Z",
      "liveness": {
        "kind": "draining",
        "requested_at": "2026-12-23T04:28:30Z"
      },
      "start": {
        "death_span_ms": 185000,
        "claim_lease_ms": 60000,
        "profile": {
          "beat_interval_ms": 30000,
          "self_stop_after_ms": 120000,
          "drain_timeout_ms": 300000,
          "claims_past_seats": 0,
          "connections": 10,
          "isolated": {
            "children": 2,
            "seats_per_child": 1,
            "connections_per_child": 2,
            "replaced_after_tasks": 100,
            "replaced_above_bytes": null
          },
          "shared_async": {
            "children": 2,
            "seats_per_child": 20,
            "connections_per_child": 20,
            "replaced_after_tasks": null,
            "replaced_above_bytes": 536870912
          },
          "shared_thread": null,
          "turns": {
            "linger_ms": 2000,
            "time_slice_ms": 10000,
            "time_limit_ms": 60000,
            "crash_limit": 3
          }
        }
      },
      "snapshot": null
    },
    {
      "worker_id": 9,
      "started_at": "2026-12-23T04:26:40Z",
      "last_beat_at": "2026-12-23T04:28:38Z",
      "liveness": {
        "kind": "stopped",
        "stopped_at": "2026-12-23T04:27:40Z"
      },
      "start": {
        "death_span_ms": 185000,
        "claim_lease_ms": 60000,
        "profile": {
          "beat_interval_ms": 30000,
          "self_stop_after_ms": 120000,
          "drain_timeout_ms": 300000,
          "claims_past_seats": 0,
          "connections": 10,
          "isolated": {
            "children": 2,
            "seats_per_child": 1,
            "connections_per_child": 2,
            "replaced_after_tasks": 100,
            "replaced_above_bytes": null
          },
          "shared_async": {
            "children": 2,
            "seats_per_child": 20,
            "connections_per_child": 20,
            "replaced_after_tasks": null,
            "replaced_above_bytes": 536870912
          },
          "shared_thread": null,
          "turns": {
            "linger_ms": 2000,
            "time_slice_ms": 10000,
            "time_limit_ms": 60000,
            "crash_limit": 3
          }
        }
      },
      "snapshot": null
    },
    {
      "worker_id": 10,
      "started_at": "2026-12-23T04:26:40Z",
      "last_beat_at": "2026-12-23T04:28:38Z",
      "liveness": {
        "kind": "dead",
        "dead_at": "2026-12-23T04:27:30Z"
      },
      "start": {
        "death_span_ms": 185000,
        "claim_lease_ms": 60000,
        "profile": {
          "beat_interval_ms": 30000,
          "self_stop_after_ms": 120000,
          "drain_timeout_ms": 300000,
          "claims_past_seats": 0,
          "connections": 10,
          "isolated": {
            "children": 2,
            "seats_per_child": 1,
            "connections_per_child": 2,
            "replaced_after_tasks": 100,
            "replaced_above_bytes": null
          },
          "shared_async": {
            "children": 2,
            "seats_per_child": 20,
            "connections_per_child": 20,
            "replaced_after_tasks": null,
            "replaced_above_bytes": 536870912
          },
          "shared_thread": null,
          "turns": {
            "linger_ms": 2000,
            "time_slice_ms": 10000,
            "time_limit_ms": 60000,
            "crash_limit": 3
          }
        }
      },
      "snapshot": null
    }
  ],
  "database_time": "2026-12-23T04:28:40Z",
  "database_round_trip_ms": 0.8
} satisfies WorkerFactsRead;

export const workerLoad = {
  "worker_id": 7,
  "window": "HOUR",
  "from": "2026-12-23T04:26:40Z",
  "until": "2026-12-23T05:26:40Z",
  "bucket_seconds": 15,
  "gap_after_seconds": 120,
  "points": [
    {
      "from": "2026-12-23T04:26:40Z",
      "seats": 7,
      "seats_down": 1,
      "seats_busy": 2,
      "seats_busy_mean": 1.0,
      "attempts_claimed": 1,
      "cpu_millicores": 250,
      "children_cpu_millicores": 1500,
      "memory_bytes": null,
      "children_memory_bytes": null
    },
    {
      "from": "2026-12-23T04:27:10Z",
      "seats": 7,
      "seats_down": 1,
      "seats_busy": 5,
      "seats_busy_mean": 2.5,
      "attempts_claimed": 1,
      "cpu_millicores": 250,
      "children_cpu_millicores": 1500,
      "memory_bytes": 1000000,
      "children_memory_bytes": null
    },
    {
      "from": "2026-12-23T04:51:40Z",
      "seats": 7,
      "seats_down": 1,
      "seats_busy": 7,
      "seats_busy_mean": 3.5,
      "attempts_claimed": 1,
      "cpu_millicores": 250,
      "children_cpu_millicores": 1500,
      "memory_bytes": 3000000,
      "children_memory_bytes": null
    },
    {
      "from": "2026-12-23T04:52:10Z",
      "seats": 7,
      "seats_down": 1,
      "seats_busy": 0,
      "seats_busy_mean": 0.0,
      "attempts_claimed": 1,
      "cpu_millicores": 250,
      "children_cpu_millicores": 1500,
      "memory_bytes": 2000000,
      "children_memory_bytes": null
    }
  ]
} satisfies WorkerLoad;

export const workerConfiguration = {
  "worker_id": 7,
  "death_span_ms": 185000,
  "claim_lease_ms": 60000,
  "profile": {
    "beat_interval_ms": 30000,
    "self_stop_after_ms": 120000,
    "drain_timeout_ms": 300000,
    "claims_past_seats": 0,
    "connections": 10,
    "isolated": {
      "children": 2,
      "seats_per_child": 1,
      "connections_per_child": 2,
      "replaced_after_tasks": 100,
      "replaced_above_bytes": null
    },
    "shared_async": {
      "children": 2,
      "seats_per_child": 20,
      "connections_per_child": 20,
      "replaced_after_tasks": null,
      "replaced_above_bytes": 536870912
    },
    "shared_thread": null,
    "turns": {
      "linger_ms": 2000,
      "time_slice_ms": 10000,
      "time_limit_ms": 60000,
      "crash_limit": 3
    }
  },
  "queues": [
    {
      "queue": "reports",
      "priority": 10
    },
    {
      "queue": "default",
      "priority": 50
    }
  ]
} satisfies WorkerConfiguration;

export const pausedQueues = [
  {
    "queue_name": "bulk",
    "paused_at": "2026-12-23T04:27:10Z"
  }
] satisfies PausedQueue[];

export const feedGroup = {
  "position": "fp_1",
  "sequenced_at": "2026-12-23T04:28:40Z",
  "events": [
    {
      "kind": "TASK_RUN_SENT",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "TASK_RUN_ENDED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "ATTEMPT_SUPERSEDED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "WORKFLOW_RUN_STARTED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "SIGNAL_RECEIVED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "WAKE_UP_ENDED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "WORKFLOW_RUN_EVENT",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "CHILD_PROCESS_INCIDENT",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "SCHEDULE_FIRE_REFUSED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "HELD_CALL_REFUSED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    },
    {
      "kind": "TASK_PLACEMENT_CHANGED",
      "subject": "wr_AQIBkKPAAABwAIAAAAAAAAAKFD6XKg",
      "other": "tr_AQEBkKPAAABwAIAAAAAAAAABGOp1ow",
      "code": 1,
      "detail": 0,
      "number": 4,
      "at": "2026-12-23T04:28:39Z"
    }
  ]
} satisfies FeedGroup;

export const commandAnswer = {
  "command_id": "0190a3c0-0000-7000-8000-000000000046",
  "outcome": "APPLIED",
  "at": "2026-12-23T04:28:40Z"
} satisfies CommandAnswer;

export const refusal = {
  "code": "RUN_ALREADY_ENDED",
  "detail": "the run ended before the command"
} satisfies ErrorBody;

export const queryValueRefusal = {
  "code": "QUERY_VALUE_NOT_ACCEPTED",
  "detail": "owner \"LOST\" is not accepted; accepted values: CODE, DATA",
  "parameter": "owner",
  "value": "LOST",
  "accepted": [
    "CODE",
    "DATA"
  ]
} satisfies ErrorBody;
