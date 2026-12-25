# ADR-004: SQLite metadata index

**Decision.** Metadata lives in SQLite (WAL, busy timeout, versioned migrations) on local
disk; data lives on pluggable backends.

**Why.** No external infrastructure for history and inspection; indexes for search; safe
concurrent recording on one host. SQLite on network file systems is unsafe, so metadata stays
local even when data is on an object store.
