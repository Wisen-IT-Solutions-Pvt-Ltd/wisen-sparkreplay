# ADR-003: Manifest-last snapshot publication

**Decision.** Spark writes into a fresh directory; files are listed and hashed; the manifest
is written as one object; then the metadata row becomes complete.

**Why.** Object stores have no atomic directory rename. A single-object PUT is atomic, so a
snapshot is complete exactly when its manifest exists and the index says so.
