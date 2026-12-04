"""Core workflow models for DAG-based task orchestration."""

# Re-export all public symbols for backward compatibility.
# External code can continue to use:
#   from horsies.core.models.workflow import TaskNode, GraphWorkflowSpec, ...

from horsies.core.models.workflow.enums import (
    OkT as OkT,
    OkT_co as OkT_co,
    OutT as OutT,
    WorkflowStatus,
    WORKFLOW_TERMINAL_STATES,
    WorkflowNodeStatus,
    WORKFLOW_NODE_TERMINAL_STATES,
    OnError,
)
from horsies.core.models.workflow.allow_failed import (
    AllowFailed,
    AllowFailedAll,
    AllowFailedDependencies,
    AllowFailedNone,
    AllowFailedOnly,
)
from horsies.core.models.workflow.nodes import (
    NodeKey,
    TaskNode,
    GraphWorkflowNode,
    AnyNode,
    SuccessCase,
    SuccessPolicy,
)
from horsies.core.models.workflow.no_output import NoGraphOutput
from horsies.core.models.workflow.typing_utils import (
    NODE_ID_PATTERN as NODE_ID_PATTERN,
    node_id_from_text,
    validate_builder_output_match,
)
from horsies.core.models.workflow.context import (
    ChildRunSummary,
    GraphMetadata,
    GraphContextMissingId,
    NodeNotInContext,
    GraphContext,
)
from horsies.core.models.workflow.handle import (
    GraphNodeInfo,
    GraphWorkflowHandle,
)
from horsies.core.models.workflow.handle_types import (
    WorkflowHandleAsyncContext,
    WorkflowHandleDatabaseOperationFailed,
    WorkflowHandleErrorCode,
    WorkflowHandleInvalidWorkflowId,
    WorkflowHandleError,
    HandleResult,
    WorkflowHandleResumeRecoveryFailed,
    WorkflowHandleStoredDataInvalid,
    WorkflowHandleNotFound,
)
from horsies.core.models.workflow.spec import GraphWorkflowSpec
from horsies.core.models.workflow.builder import (
    GraphWorkflowBuilder,
    GraphWorkflowCall,
    GraphWorkflowNodeFactory,
)

# Backward compatibility: re-export WorkflowValidationError
from horsies.core.errors import WorkflowValidationError

__all__ = [
    # enums
    'OkT',
    'OkT_co',
    'OutT',
    'WorkflowStatus',
    'WORKFLOW_TERMINAL_STATES',
    'WorkflowNodeStatus',
    'WORKFLOW_NODE_TERMINAL_STATES',
    'OnError',
    # allow failed
    'AllowFailed',
    'AllowFailedAll',
    'AllowFailedDependencies',
    'AllowFailedNone',
    'AllowFailedOnly',
    # nodes
    'NodeKey',
    'TaskNode',
    'GraphWorkflowNode',
    'AnyNode',
    'SuccessCase',
    'SuccessPolicy',
    'NoGraphOutput',
    # typing utils
    'NODE_ID_PATTERN',
    'node_id_from_text',
    'validate_builder_output_match',
    # context
    'ChildRunSummary',
    'GraphMetadata',
    'GraphContextMissingId',
    'NodeNotInContext',
    'GraphContext',
    # handle
    'GraphNodeInfo',
    'GraphWorkflowHandle',
    # handle types
    'WorkflowHandleAsyncContext',
    'WorkflowHandleDatabaseOperationFailed',
    'WorkflowHandleErrorCode',
    'WorkflowHandleInvalidWorkflowId',
    'WorkflowHandleError',
    'HandleResult',
    'WorkflowHandleResumeRecoveryFailed',
    'WorkflowHandleStoredDataInvalid',
    'WorkflowHandleNotFound',
    # spec
    'GraphWorkflowSpec',
    # builder
    'GraphWorkflowBuilder',
    'GraphWorkflowCall',
    'GraphWorkflowNodeFactory',
    # errors
    'WorkflowValidationError',
]
