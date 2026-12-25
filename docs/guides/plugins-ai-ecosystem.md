# Plugins, AI assistant and Wisen ecosystem

## Plugins

Entry-point groups: `wisen_sparkreplay.storage`, `.rules`, `.exporters`, `.providers`,
`.validators`, `.sources`. A plugin may declare `PLUGIN_API = "1"` and `CAPABILITIES`.

```toml
[project.entry-points."wisen_sparkreplay.rules"]
my_rules = "my_pkg.rules:register"      # def register(registry): registry.rule(...)(check)
```

`sparkreplay plugins list` shows what loaded and why others failed. Plugins are trusted local
code: they are not sandboxed, and nothing is downloaded or installed automatically.

## AI assistant (optional)

```yaml
ai: {enabled: true, provider: anthropic}      # or openai / openai-compatible with model and base_url
```

```python
assistant = replay.assistant(authorize=True)
assistant.preview_payload("Explain the run", {...})   # exactly what would be sent
assistant.explain_run("run_001").text()
```

Capabilities: explain runs, summarize graphs, explain replay failures, suggest boundaries and
snapshots, explain diffs, nondeterminism and drift, recommend improvements and draft
investigation reports. Off by default. Payloads contain metadata, never rows, with
credentials, paths, emails and SQL literals redacted. Evidence is wrapped as untrusted data
with instruction-like lines neutralized, and answers must match a JSON schema (one retry).
Request and size budgets apply. Answers are labelled "AI suggestion - not verified replay
evidence", generated code is never executed, and the assistant cannot change artifacts. The
Anthropic provider uses `claude-opus-5-5` with server-side refusal fallbacks by default.

## Wisen ecosystem

```python
from wisen_sparkreplay.integrations import export_interchange, import_document, optimization_experiment, migration_check

export_interchange(replay, "run_001", "run_001.interchange.json")      # wisen.spark.interchange/v1
import_document(replay, "run_001", "optimizer-report.json", kind="sparkoptimizer")
optimization_experiment(replay, before="run_001", after="run_002")    # same outputs? timings?
migration_check(replay, source_run="spark35_run", target_run="spark40_run")
```

The interchange format is plain JSON, so wisen-sparkoptimizer, wisen-sparkforensics and
wisen-sparkmigration (or any tool) can read and write it without importing this package.
Imported documents are untrusted attachments, not evidence.
