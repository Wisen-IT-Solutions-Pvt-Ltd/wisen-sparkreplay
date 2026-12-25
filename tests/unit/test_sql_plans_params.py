import math
from datetime import date, datetime
from decimal import Decimal

import pytest

from wisen_sparkreplay.exceptions import ReplayError
from wisen_sparkreplay.recording.params import ReplayExpr, decode, display_call, encode_call, expr, iter_texts
from wisen_sparkreplay.recording.plans import normalize_plan, plan_fingerprints
from wisen_sparkreplay.sql import classify_sql, referenced_tables, sql_fingerprint


@pytest.mark.parametrize(
    ("sql", "category"),
    [
        ("SELECT * FROM t", "read_only"),
        ("  -- c\n with a as (select 1) select * from a", "read_only"),
        ("WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a", "data_write"),
        ("insert into t values (1)", "data_write"),
        ("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE", "data_write"),
        ("DROP TABLE t", "catalog_write"),
        ("CREATE TABLE x AS SELECT 1", "catalog_write"),
        ("SET spark.sql.shuffle.partitions=2", "session"),
        ("select 'DROP TABLE x' as s", "read_only"),
    ],
)
def test_sql_classification(sql, category):
    assert classify_sql(sql).category == category


def test_referenced_tables_excludes_ctes():
    sql = "WITH recent AS (SELECT * FROM db.orders) SELECT * FROM recent JOIN customers c ON 1=1"
    assert referenced_tables(sql) == ["db.orders", "customers"]


def test_sql_fingerprint_whitespace_and_literals():
    assert sql_fingerprint("select  a\nfrom t") == sql_fingerprint("select a from t")
    assert sql_fingerprint("select a from t where x = 1", literals=False) == sql_fingerprint(
        "select a from t where x = 2", literals=False
    )


PLAN = """== Parsed Logical Plan ==
'Filter ('id > 1)
== Analyzed Logical Plan ==
id: bigint
Filter (id#12L > cast(1 as bigint))
+- Relation [id#12L] parquet
== Optimized Logical Plan ==
Filter (isnotnull(id#12L) AND (id#12L > 1))
== Physical Plan ==
*(1) Filter (isnotnull(id#12L) AND (id#12L > 1))
+- *(1) ColumnarToRow
   +- FileScan parquet [id#12L] Batched: true, Location: InMemoryFileIndex(1 paths)[file:/tmp/a], PartitionFilters: []
"""


def test_plan_fingerprints_ignore_unstable_ids():
    other = PLAN.replace("#12L", "#99L").replace("file:/tmp/a", "file:/other/b").replace("*(1)", "*(7)")
    assert plan_fingerprints(PLAN) == plan_fingerprints(other)
    assert set(plan_fingerprints(PLAN)) == {"analyzed", "optimized", "physical"}
    assert "#" in normalize_plan(PLAN) and "#12" not in normalize_plan(PLAN)


def test_encode_decode_roundtrip_structured_values():
    inputs = ["DF0", "DF1"]
    sentinel = object()

    def resolver(v):
        return 1

    args = (
        expr("lower(name)"),
        ("a", "b"),
        {"x": 1.5},
        datetime(2026, 1, 2, 3, 4),
        date(2026, 1, 2),
        Decimal("1.25"),
        float("nan"),
        None,
        True,
    )
    enc, issues, needs = encode_call(args, {"how": "left"}, resolver)
    assert not issues and not needs
    dec = decode(enc["args"], inputs, keep_expr=True)
    assert isinstance(dec[0], ReplayExpr) and dec[0].sql == "lower(name)"
    assert dec[1] == ("a", "b") and dec[2] == {"x": 1.5} and dec[3] == datetime(2026, 1, 2, 3, 4)
    assert dec[4] == date(2026, 1, 2) and dec[5] == Decimal("1.25") and math.isnan(dec[6])
    assert "lower(name)" in iter_texts(enc)
    assert display_call("select", enc).startswith("select(expr('lower(name)')")
    assert sentinel  # unused


def test_unencodable_values_make_step_non_replayable():
    enc, issues, _ = encode_call((lambda x: x, object()), {}, lambda v: 0)
    assert len(issues) == 2
    with pytest.raises(ReplayError):
        decode(enc["args"][0], [])
    with pytest.raises(ReplayError):
        decode(enc["args"][1], [])


def test_expr_validation():
    with pytest.raises(ValueError):
        expr("")
    assert expr("a") == expr("a") and hash(expr("a")) == hash(expr("a"))
