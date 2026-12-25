# ADR-005: One SQL generator for Spark and DuckDB diffs

**Decision.** Dataset comparison is generated as SQL with small dialect hooks (quoting, epoch
functions, complex-type normalization) and runs on Spark (distributed) or DuckDB (offline).

**Why.** One algorithm, tested against a Python reference with property tests; only aggregates
and bounded samples reach the driver.
