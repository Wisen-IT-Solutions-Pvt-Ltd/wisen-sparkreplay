# FAQ

**Is this a cache or a checkpoint manager?** No. Snapshots are explicit, durable evidence with
manifests and hashes. The point is recording, inspecting, replaying and validating.

**Can it replay any Spark job exactly?** No. It replays what it recorded in a structured form,
from captured or pinned inputs, and tells you exactly where it cannot.

**Does it slow my pipeline down?** Recording adds a per-run fixed cost and the cost of the
snapshots you request; see [Performance](performance.md).

**Does it work without Spark?** History, graphs, timelines, previews, profiles, DuckDB diffs,
validation of captured snapshots, rules, scores, reports, commits, tags, bundles and GC do.

**Will it ever re-run my production writes?** No.

**Where do credentials go?** Nowhere: they are never recorded.

**Can I use it with Databricks or EMR?** It uses only public PySpark APIs and is expected to
work in classic mode, but these platforms are not validated yet.
