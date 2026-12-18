"""The dict form that Python and the Rust bridge exchange: what Python hands to the core, and what the bridge hands back."""

# SAFETY: the bridge reads each key by name and extracts each value into its Rust type, and it refuses a value of the wrong kind; `_core.pyi` types the boundary the same way.
type BridgeDict = dict[str, object]
