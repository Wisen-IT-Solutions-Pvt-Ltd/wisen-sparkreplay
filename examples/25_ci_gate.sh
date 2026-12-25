#!/usr/bin/env sh
# CLI regression gate (run 20_ci_regression.py first). Exit codes: 0 passed, 1 failed, 2 inconclusive.
set -e
REPO=examples/output/20
sparkreplay --repo "$REPO" history
sparkreplay --repo "$REPO" ci check --baseline production-v1 --candidate latest:customer_etl --key country --junit examples/output/replay-junit.xml || echo "gate exit code $?"
