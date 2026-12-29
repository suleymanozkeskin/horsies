/* The declarations of the native addon of Perennial, written by `napi build`. */
/* eslint-disable */

/** The answer of every addon function: its value, or why it threw. */
export type NativeEnvelope<T> =
  | { kind: 'value'; value: T }
  | { kind: 'thrown'; thrown: NativeThrown }

export interface NativeClientCreateOutcome {
  ok: boolean
  client?: CoreClient | null
  problems?: Array<NativeCheckProblem> | null
}

export interface NativeTestRuntimeCreateOutcome {
  ok: boolean
  runtime?: CoreTestRuntime | null
  kind?: string | null
  problems?: Array<NativeCheckProblem> | null
  refusalMeta?: Uint8Array | null
}

export interface NativeTaskInvocation {
  taskName: string
  attempt: CoreAttempt
  input: Uint8Array
  place: NativeBodyPlace
}

export interface NativeDbStepInvocation {
  taskName: string
  tx: CoreStepTx
  input: Uint8Array
  place: NativeBodyPlace
}

export interface NativeDurableInvocation {
  workflowName: string
  version: number
  context: CoreDurableContext
  place: NativeBodyPlace
}
