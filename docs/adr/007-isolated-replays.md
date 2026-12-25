# ADR-007: Isolated replays

**Decision.** Replays run in `spark.newSession()` with recorded SQL settings, write only into
the repository, and never repeat the original run's external writes.

**Why.** Replays must be safe to run against production-like environments; reproducing a
write is a separate, explicit operation outside this package.
