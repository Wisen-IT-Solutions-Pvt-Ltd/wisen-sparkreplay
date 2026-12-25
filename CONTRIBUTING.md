# Contributing

Thank you for helping. Please open an issue before large changes.

```bash
pip install -e ".[dev,spark]"
pre-commit install
ruff check . && ruff format --check . && mypy
pytest                 # Spark tests run when PySpark and Java are available
python tools/gen_docs.py --check
mkdocs build --strict
```

Rules of the house:

- No claim without evidence: a feature that cannot verify something reports *inconclusive*
  or *unsupported*; tests must include the negative case.
- Never execute or unpickle anything read from a repository or bundle.
- Destructive operations need a dry run and explicit approval.
- New diagnostic rules need a description, replay impact, remediation, the evidence they
  require and a test that triggers them.
- Keep optional dependencies optional: core imports must work without PySpark, DuckDB, FastAPI
  or AI SDKs.
- Commit messages: imperative mood, explain the why.
