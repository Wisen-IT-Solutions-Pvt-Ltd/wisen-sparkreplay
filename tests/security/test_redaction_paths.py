import pytest

from wisen_sparkreplay.exceptions import UnsafeArchiveError
from wisen_sparkreplay.security.paths import resolve_inside, safe_relpath
from wisen_sparkreplay.security.redaction import (
    REDACTED,
    is_sensitive_key,
    redact_mapping,
    redact_sql_literals,
    redact_text,
    redact_value,
)


@pytest.mark.parametrize(
    "text",
    [
        "jdbc:postgresql://user:hunter2@db:5432/x",
        "password=hunter2",
        "fs.azure.account.key.acct.dfs.core.windows.net: hunter2",
        "Authorization: Bearer hunter2hunter2",
        "token='hunter2'",
        "AKIAABCDEFGHIJKLMNOP",
    ],
)
def test_secrets_removed(text):
    assert "hunter2" not in redact_text(text)
    assert "AKIAABCDEFGHIJKLMNOP" not in redact_text(text)


def test_mapping_and_nested():
    out, keys = redact_mapping(
        {"spark.hadoop.fs.s3a.secret.key": "x", "spark.master": "local", "url": "s3://a:b@host/p"}
    )
    assert out["spark.hadoop.fs.s3a.secret.key"] == REDACTED and out["spark.master"] == "local"
    assert "b@" not in out["url"] and set(keys) == {"spark.hadoop.fs.s3a.secret.key", "url"}
    assert redact_value({"a": [{"password": "p"}]}) == {"a": [{"password": REDACTED}]}
    assert is_sensitive_key("spark.ssl.keyStorePassword") and not is_sensitive_key("spark.sql.shuffle.partitions")


def test_sql_literals():
    assert (
        redact_sql_literals("select * from t where name = 'bob' and id = 42")
        == "select * from t where name = '?' and id = ?"
    )
    assert "c1" in redact_sql_literals("select c1 from t")


@pytest.mark.parametrize("bad", ["../x", "/etc/passwd", "C:/x", "a/../../b", "", "a\x00b", "..\\x"])
def test_unsafe_relpaths(bad):
    with pytest.raises(UnsafeArchiveError):
        safe_relpath(bad)


def test_resolve_inside_rejects_symlink_escape(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        (root / "link").symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks not permitted on this host")
    with pytest.raises(UnsafeArchiveError):
        resolve_inside(root, "link/file")
    assert resolve_inside(root, "a/b") == root / "a" / "b"
