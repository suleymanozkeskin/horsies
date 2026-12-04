---
title: Typed Node Builder
section: python
summary: Create TaskNodes with static type safety using the .node() API.
related: [workflow-api, workflow-semantics, subworkflows]
tags: [concepts, workflows, types, api]
---

# Typed Node Builder

The `.node()` method on `TaskFunction` creates `TaskNode` instances with static type checking. Type checkers (pyright, ty) validate argument names and types at development time.

## How To

### Basic Usage

```python
from datetime import timedelta
from pydantic import SecretStr
from horsies import Horsies, AppConfig, OutageTolerance, PostgresConfig, Ok, Result, TaskError

app = Horsies(AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    database=PostgresConfig(database_url=SecretStr("postgresql://...")),
))

@app.task(name='compute_score')
def compute_score(
    *,
    user_id: str,
    base_score: int,
    multiplier: float = 1.0,
) -> Result[int, TaskError]:
    return Ok(int(base_score * multiplier))

# Type-safe node construction
node = compute_score.node(node_id='score')(
    user_id='user-123',
    base_score=100,
    multiplier=1.5,
)
```

### Two-Stage Call Pattern

The API separates workflow configuration from task arguments:

<!-- check: skip partial -- uses names that the page does not define -->
```python
task.node(workflow_options)(task_arguments)
```

Stage 1 accepts workflow options (keyword-only): `waits_for`, `args_from`, `graph_context_from`, `node_id`, `allow_failed_dependencies`, `join`, `min_success`, etc.

Stage 2 accepts task arguments matching the function signature.

<!-- check: skip partial -- uses names that the page does not define -->
```python
# Separate stages
factory = fetch_user.node(
    waits_for=[auth_node],
    node_id='fetch',
)
node = factory(user_id='user-123', include_profile=True)

# Combined
node = fetch_user.node(node_id='fetch')(
    user_id='user-123',
    include_profile=True,
)
```

### With Dependencies

```python
_score_a = compute_score.node(node_id='score_a')(
    user_id='user-1',
    base_score=100,
)

_score_b = compute_score.node(node_id='score_b')(
    user_id='user-2',
    base_score=80,
)

_score_c = compute_score.node(
    waits_for=[_score_a, _score_b],
    node_id='score_c',
)(
    user_id='user-3',
    base_score=90,
)
```

### Dependency Injection with `from_node()`

Use `from_node()` to wire upstream results into downstream task arguments. It auto-adds the upstream node to `waits_for` and `args_from`. The parameter receives a `TaskOutcome[T, TaskError]`: `Succeeded(value)`, or `Failed(task_error)` with `allow_failed_dependencies=AllowFailed.ALL`:

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import TaskOutcome, from_node

@app.task(name='fetch_user')
def fetch_user(*, user_id: str) -> Result[UserData, TaskError]:
    ...

@app.task(name='process_user')
def process_user(
    *,
    user_data: TaskOutcome[UserData, TaskError],
    threshold: int = 50,
) -> Result[ProcessedUser, TaskError]:
    ...

fetch_node = fetch_user.node(node_id='fetch')(user_id='user-123')

# from_node() wires fetch_node's result into user_data
process_node = process_user.node(node_id='process')(
    user_data=from_node(fetch_node),
    threshold=70,
)
# Equivalent to:
# TaskNode(function=process_user, args_from={'user_data': fetch_node},
#          waits_for=[fetch_node], kwargs={'threshold': 70})
```

`from_node()` accepts `TaskNode` or `GraphWorkflowNode`. Passing anything else raises `GraphWorkflowValidationError` (HRS-008).

### Mixed with args_from

You can also use `TaskNode` directly for tasks receiving `args_from` injections:

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import TaskNode

fetch_node = fetch_user.node(node_id='fetch')(user_id='user-123')

process_node = TaskNode(
    function=process_user,
    waits_for=[fetch_node],
    args_from={'user_data': fetch_node},
    kwargs={'threshold': 70},
    node_id='process',
)
```

### In WorkflowDefinition

`config` can name the nodes of the same class body:

```python
from horsies import GraphWorkflowSpec, OnError

@app.graph_workflow_builder('score_workflow')
def score_workflow() -> GraphWorkflowSpec[int]:
    score_a = compute_score.node(node_id='score_a')(
        user_id='user-1',
        base_score=100,
    )
    score_b = compute_score.node(node_id='score_b')(
        user_id='user-2',
        base_score=80,
    )
    return app.graph_workflow(
        nodes=[score_a, score_b],
        output=score_b,
        on_error=OnError.FAIL,
    )
```

## Things to Avoid

**Don't pass `args_from` parameters as positional arguments to `.node()()`.**

<!-- check: skip elided -- pseudo-code or a signature, not valid Python -->
```python
# Wrong - user_data is injected at runtime, not known at construction
process_node = process_user.node(node_id='process')(
    user_data=???,  # No value to pass
    threshold=70,
)

# Correct - use args_from to declare runtime injection
process_node = process_user.node(
    node_id='process',
    args_from={'user_data': fetch_node},
)(threshold=70)
```

## API Reference

### `TaskFunction.node(**workflow_opts) -> NodeFactory[P, T]`

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `waits_for` | `Sequence[TaskNode \| GraphWorkflowNode]` | `None` | Dependencies |
| `args_from` | `dict[str, TaskNode \| GraphWorkflowNode]` | `None` | Result injection mapping |
| `graph_context_from` | `Sequence[TaskNode \| GraphWorkflowNode]` | `None` | Context sources |
| `node_id` | `str` | `None` | Stable identifier |
| `queue` | `str` | `None` | Queue override |
| `priority` | `int` | `None` | Priority override, from 1 (highest) to 100 (lowest). A value outside 1–100 raises `HRS-034` when the spec is built |
| `allow_failed_dependencies` | `AllowFailedDependencies` | `AllowFailed.NONE` | Run despite failed deps: `AllowFailed.ALL`, or `AllowFailed.ONLY([...])` for the listed deps (`join="all"` only) |
| `join` | `Literal['all', 'any', 'quorum']` | `'all'` | Dependency join semantics |
| `min_success` | `int` | `None` | Required for `join='quorum'` |
| `good_until` | `datetime` | `None` | Task expiry deadline. Must be timezone-aware: a naive `datetime` raises `HRS-035` when the spec is built |

**Returns:** `NodeFactory[P, T]` — callable with the task's original signature, returns `TaskNode[T]`.
