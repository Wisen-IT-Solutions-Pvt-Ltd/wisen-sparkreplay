from collections import Counter

import pyarrow as pa
import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from helpers import make_run
from wisen_sparkreplay.recording.params import decode, encode_call
from wisen_sparkreplay.security.redaction import redact_text
from wisen_sparkreplay.utils.jsonutil import canonical_dumps, safe_loads

pytest.importorskip("duckdb")

rows = st.lists(st.tuples(st.integers(-3, 3), st.one_of(st.none(), st.sampled_from(["a", "b"]))), max_size=25)


@settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(left=rows, right=rows)
def test_multiset_diff_matches_python_reference(tmp_path_factory, left, right):
    from wisen_sparkreplay import SparkReplay

    r = SparkReplay(repository=tmp_path_factory.mktemp("repo"))
    to_t = lambda data: pa.table(
        {"k": pa.array([x for x, _ in data], pa.int64()), "s": pa.array([y for _, y in data], pa.string())}
    )
    make_run(r.repo, "a", tables={"o": to_t(left)})
    make_run(r.repo, "b", tables={"o": to_t(right)})
    d = r.diff("a/o", "b/o", engine="duckdb", sample_limit=0)
    ca, cb = Counter(left), Counter(right)
    assert d.only_left == sum((ca - cb).values())
    assert d.only_right == sum((cb - ca).values())
    assert d.matched == sum((ca & cb).values())
    assert d.equal == (ca == cb)
    r.close()


json_values = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False) | st.text(max_size=20),
    lambda c: st.lists(c, max_size=4) | st.dictionaries(st.text(max_size=8), c, max_size=4),
    max_leaves=20,
)


@settings(max_examples=200, deadline=None)
@given(json_values)
def test_canonical_json_roundtrip(v):
    assert safe_loads(canonical_dumps(v)) == safe_loads(canonical_dumps(safe_loads(canonical_dumps(v))))


@settings(max_examples=200, deadline=None)
@given(
    st.lists(
        st.one_of(
            st.integers(), st.text(max_size=10), st.booleans(), st.none(), st.tuples(st.integers(), st.text(max_size=5))
        ),
        max_size=6,
    )
)
def test_param_encoding_roundtrip(values):
    enc, issues, _ = encode_call(tuple(values), {}, lambda v: 0)
    assert not issues
    assert decode(enc["args"], []) == [tuple(v) if isinstance(v, tuple) else v for v in values]


@settings(max_examples=200, deadline=None)
@given(st.text(max_size=60))
def test_redaction_is_idempotent(text):
    once = redact_text(text)
    assert redact_text(once) == once
