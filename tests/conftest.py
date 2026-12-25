"""Shared fixtures. Spark tests are skipped when PySpark or a Java runtime is unavailable."""

from __future__ import annotations

import json
import os
import shutil

import pytest


def _java_available() -> bool:
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    if not _java_available():
        pytest.skip("no Java runtime (set JAVA_HOME)")
    from pyspark.sql import SparkSession

    b = (
        SparkSession.builder.master("local[2]")
        .appName("wisen-sparkreplay-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "1g")
    )
    # Extra test-only settings, e.g. a Hadoop filesystem shim on Windows hosts.
    for k, v in json.loads(os.environ.get("WSR_TEST_SPARK_CONF", "{}")).items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture()
def repo_dir(tmp_path):
    return tmp_path / "repo"


@pytest.fixture()
def replay(repo_dir):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=repo_dir)
    yield r
    r.close()


@pytest.fixture()
def sreplay(spark, repo_dir):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(spark=spark, repository=repo_dir)
    yield r
    r.close()
