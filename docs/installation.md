# Installation

```bash
pip install wisen-sparkreplay                 # offline: history, inspection, reports, rules (no Java)
pip install "wisen-sparkreplay[spark]"        # + PySpark for recording and replay
pip install "wisen-sparkreplay[duckdb]"       # + offline dataset comparison and full-scan profiles
pip install "wisen-sparkreplay[dashboard]"    # + FastAPI/Uvicorn dashboard
pip install "wisen-sparkreplay[delta]"        # + delta-spark
pip install "wisen-sparkreplay[s3]"           # + fsspec/s3fs   ([azure]: adlfs, [gcp]: gcsfs)
pip install "wisen-sparkreplay[streaming]"    # PySpark for Structured Streaming capture
pip install "wisen-sparkreplay[ai]"           # + OpenAI and Anthropic SDKs (assistant stays off until enabled)
pip install "wisen-sparkreplay[all]"          # every extra except PySpark
```

PySpark is an extra because Spark distributions (Databricks, EMR, Dataproc, spark-submit)
ship their own copy, which a pip-installed one must not shadow. Requirements: Python 3.10+;
for Spark features, PySpark 3.4+ and Java 17 or 21.

Check the installation:

```bash
sparkreplay doctor
```
