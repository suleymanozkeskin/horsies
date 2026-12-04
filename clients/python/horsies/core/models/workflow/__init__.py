"""Core workflow models for DAG-based task orchestration."""

# Re-export all public symbols for backward compatibility.
# External code can continue to use:
#   from horsies.core.models.workflow import TaskNode, WorkflowSpec, ...

from horsies.core.models.workflow.enums import (
    OkT as OkT,
    OkT_co as OkT_co,
    OutT as OutT,
    RunState,
    RUN_TERMINAL_STATES,
    GraphNodeStatus,
    WORKFLOW_NODE_TERMINAL_STATES,
    OnError,
)
from horsies.core.models.workflow.nodes import (
    NodeKey,
    TaskNode,
    SubWorkflowNode,
    AnyNode,
    SuccessCase,
    SuccessPolicy,
)
from horsies.core.models.workflow.no_output import NoWorkflowOutput
from horsies.core.models.workflow.typing_utils import (
    NODE_ID_PATTERN as NODE_ID_PATTERN,
    node_id_from_text,
    validate_workflow_generic_output_match,
)
from horsies.core.models.workflow.context import (
    SubWorkflowSummary,
    WorkflowMetadata,
    GraphContextMissingId,
    NodeNotInContext,
    WorkflowContext,
)
from horsies.core.models.workflow.handle import (
    WorkflowNodeInfo,
    WorkflowHandle,
)
from horsies.core.models.workflow.handle_types import (
    RunHandleAsyncContext,
    RunHandleDatabaseOperationFailed,
    RunHandleErrorCode,
    WorkflowHandleInvalidWorkflowId,
    RunHandleError,
    HandleResult,
    RunHandleResumeRecoveryFailed,
    RunHandleStoredDataInvalid,
    RunHandleNotFound,
)
from horsies.core.models.workflow.spec import WorkflowSpec
from horsies.core.models.workflow.definition import (
    WorkflowDefinitionMeta as WorkflowDefinitionMeta,
    WorkflowDefinition,
    WorkflowDefinitionConfig,
)

# Backward compatibility: re-export WorkflowValidationError
from horsies.core.errors import WorkflowValidationError

__all__ = [
    # enums
    'OkT',
    'OkT_co',
    'OutT',
    'RunState',
    'RUN_TERMINAL_STATES',
    'GraphNodeStatus',
    'WORKFLOW_NODE_TERMINAL_STATES',
    'OnError',
    # nodes
    'NodeKey',
    'TaskNode',
    'SubWorkflowNode',
    'AnyNode',
    'SuccessCase',
    'SuccessPolicy',
    'NoWorkflowOutput',
    # typing utils
    'NODE_ID_PATTERN',
    'node_id_from_text',
    'validate_workflow_generic_output_match',
    # context
    'SubWorkflowSummary',
    'WorkflowMetadata',
    'GraphContextMissingId',
    'NodeNotInContext',
    'WorkflowContext',
    # handle
    'WorkflowNodeInfo',
    'WorkflowHandle',
    # handle types
    'RunHandleAsyncContext',
    'RunHandleDatabaseOperationFailed',
    'RunHandleErrorCode',
    'WorkflowHandleInvalidWorkflowId',
    'RunHandleError',
    'HandleResult',
    'RunHandleResumeRecoveryFailed',
    'RunHandleStoredDataInvalid',
    'RunHandleNotFound',
    # spec
    'WorkflowSpec',
    # definition
    'WorkflowDefinition',
    'WorkflowDefinitionConfig',
    'WorkflowDefinitionMeta',
    # errors
    'WorkflowValidationError',
]
