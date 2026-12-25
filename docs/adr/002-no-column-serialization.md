# ADR-002: Column objects are not serialized

**Context.** PySpark offers no public, lossless Column serialization. In Spark 4, `str(col)`
renders an internal prefix form (`and(>(id, 1), ...)`) that is not valid SQL, and the classic
`_jc.expr()` accessor no longer exists.

**Decision.** Column arguments are recorded as display text and make the step
non-replayable. `expr("...")` (Spark SQL text), strings, structured arguments and registered
functions are replayable.

**Consequences.** Users choose replayability explicitly; nothing is guessed from text.
