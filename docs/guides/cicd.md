# CI/CD regression testing

```python
baseline = replay.resolve("production-v1")
candidate = replay.replay(baseline, pipeline=current_pipeline)   # current code, recorded inputs
validation = replay.validate(original=baseline, replayed=candidate, policy={"keys": ["country"]})
validation.assert_equivalent()
```

```bash
sparkreplay ci check --baseline production-v1 --candidate latest:customer_etl \
    --key country --fail-on high --max-env-severity medium --junit replay-junit.xml --json gate.json
sparkreplay ci template github     # also gitlab, jenkins, azure, generic
```

The gate combines validation, diagnostics at or above `--fail-on`, environment drift and
(optionally) graph changes. Exit codes: 0 passed, 1 failed, 2 inconclusive (failure unless
`--allow-inconclusive`), 3 usage error. CI jobs read the baseline's captured inputs from a
repository and write only into it: no production data access or credentials are needed.
