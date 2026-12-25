# Dashboard and reports

## Dashboard

```bash
pip install "wisen-sparkreplay[dashboard]"
sparkreplay dashboard                       # http://127.0.0.1:8765
SPARKREPLAY_TOKEN=... sparkreplay dashboard --host 0.0.0.0 --token-env SPARKREPLAY_TOKEN
```

Read-only views: execution history (status, branches, tags, commits, readiness, validation,
snapshot coverage), graph explorer (snapshot boundaries, unreplayable and failed steps),
time-travel debugger (states, schemas, bounded masked previews), replay planner (boundaries,
strategies, blockers, deviations, approvals, side effects, cost; planning only), comparison,
branches, storage (usage, largest snapshots, cleanup candidates) and reproducibility (scores,
determinism, diagnostics). Off localhost it requires a bearer token.

## Reports

```bash
sparkreplay report generate run_001 --format html     # json, yaml, markdown, csv, text, junit
```

24 sections, from the executive summary to the technical appendix. HTML is one self-contained,
autoescaped file without scripts; print it for PDF. Rows are never included.
