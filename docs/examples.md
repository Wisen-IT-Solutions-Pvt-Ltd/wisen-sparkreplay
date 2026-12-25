# Examples

All examples in `examples/` run as they are (`python examples/01_record_pipeline.py`; some need
an earlier example's repository). They write to `examples/output/`.

| # | Example | Spark |
|---|---|---|
| 01 | record a pipeline with inputs, named steps and snapshots | yes |
| 02 | inspect history, graph, timeline and snapshots offline | no |
| 03 | strict full replay validated against the original | yes |
| 04 | selective replay through a checkpoint | yes |
| 05 | time-travel debugger: captured, schema-only and recomputed states | yes |
| 06 | breakpoints with snapshots and a registered predicate | yes |
| 07 | experimental branch with an override, originals untouched | yes |
| 08 | compare two runs; keyed diff with tolerance | yes |
| 09 | offline diff with DuckDB | no |
| 10 | nondeterminism findings; recorded seeds and times | yes |
| 11 | failure recovery from a checkpoint with a corrected function | yes |
| 12 | commits and protected tags | no |
| 13 | environment manifest, drift and reproduction candidates | yes |
| 14 | bundles: export, verify, import | no |
| 15 | Spark SQL with a registered UDF, replayed | yes |
| 16 | reports in seven formats | no |
| 17 | readiness scores and diagnostic rules | no |
| 18 | garbage collection with protections | yes |
| 19 | Structured Streaming capture and isolated batch replay | yes |
| 20 | CI regression: current code on recorded inputs, gate | yes |
| 21 | policies with profiles, pipelines and overrides | no |
| 22 | dataset versions across runs | yes |
| 23 | dashboard (`--check` exercises the API) | no |
| 24 | AI assistant with the offline echo provider | no |
| 25 | CLI CI gate (shell) | no |

That is 25 runnable examples; the long-term documentation target is 50.
