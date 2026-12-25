# ADR-001: Structured operation descriptors

**Decision.** A recorded step is `(op, op_version, inputs, structured params)`; replay calls the
same public DataFrame method by name from an allowlist.

**Why.** Logical/physical plans are not lossless or portable representations of the program
(optimizations, generated ids, version-specific operators); pickles execute code on load.
Descriptors are inspectable, diffable and safe.

**Consequences.** Methods outside the allowlist are recorded as `untracked:*` and need a
snapshot to be crossed during replay.
