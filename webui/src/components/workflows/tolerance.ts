import { assertNever } from '@/lib/exhaustive';
import type { NodeAllowFailed, WorkflowNode } from '@/types/workflows';

/** The label of a node in the graph: its id, else its task name, else its index. */
export const nodeLabel = (node: WorkflowNode): string =>
  node.node_id ?? node.task_name ?? `#${node.node_index}`;

/** The labels of the dependencies that a node tolerates, in index order. An
 * index that names no node of the run reads as `#<index>`. */
export function toleratedLabels(
  indices: readonly number[],
  nodes: readonly WorkflowNode[]
): string[] {
  return indices.map(index => {
    const named = nodes.find(candidate => candidate.node_index === index);
    return named === undefined ? `#${index}` : nodeLabel(named);
  });
}

/** The sentence that says what the mark of a node means; null for a node that
 * tolerates nothing. */
export function toleranceFact(
  allow: NodeAllowFailed,
  nodes: readonly WorkflowNode[]
): string | null {
  switch (allow.kind) {
    case 'none':
      return null;
    case 'all':
      return 'Tolerant join (dashed border): the node runs even when a dependency failed.';
    case 'only':
      return (
        'Partial tolerant join (dotted border): the node runs when only ' +
        `${toleratedLabels(allow.dependency_indices, nodes).join(', ')} failed; ` +
        'any other failed dependency skips it.'
      );
    default:
      return assertNever(allow, 'node tolerance');
  }
}

/** The CSS border style of the card of a node: none draws no style change. */
export function toleranceBorderStyle(allow: NodeAllowFailed): 'solid' | 'dashed' | 'dotted' {
  switch (allow.kind) {
    case 'none':
      return 'solid';
    case 'all':
      return 'dashed';
    case 'only':
      return 'dotted';
    default:
      return assertNever(allow, 'node tolerance');
  }
}
