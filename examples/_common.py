"""Shared setup for the examples: a local Spark session and a fresh repository under examples/output."""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

OUT = Path(__file__).parent / "output"


def spark_session():
    from pyspark.sql import SparkSession

    b = (
        SparkSession.builder.master("local[2]")
        .appName("wisen-sparkreplay-examples")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
    )
    for k, v in json.loads(os.environ.get("WSR_TEST_SPARK_CONF", "{}")).items():  # optional host-specific settings
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    return s


def fresh_repo(name: str) -> Path:
    path = OUT / name
    shutil.rmtree(path, ignore_errors=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


CUSTOMERS = [
    (1, "  Ann ", "ann@example.com", "IN", True, 120.0),
    (2, "Bob", "bob@example.com", "US", False, 80.0),
    (3, "Cy", "cy@example.com", "IN", True, None),
    (4, "Dee", "dee@example.com", "US", True, 55.5),
    (5, "Eve", "eve@example.com", "DE", True, 10.0),
]
CUSTOMER_COLUMNS = ["id", "name", "email", "country", "active", "amount"]
ORDERS = [(10, 1, 30.0), (11, 1, 12.5), (12, 3, 7.0), (13, 4, 99.0), (14, 5, 1.0), (15, 9, 5.0)]
ORDER_COLUMNS = ["order_id", "customer_id", "total"]


def customers(spark):
    return spark.createDataFrame(CUSTOMERS, CUSTOMER_COLUMNS)


def orders(spark):
    return spark.createDataFrame(ORDERS, ORDER_COLUMNS)
