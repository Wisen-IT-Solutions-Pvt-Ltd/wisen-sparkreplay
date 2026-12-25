"""Execution environment capture, comparison and reproduction assistance.

Every captured value carries a provenance: observed directly, supplied by the user, inferred
(for example the Scala version from the jar names shipped with PySpark) or missing. Only
allowlisted environment variables are read, and Spark configuration is redacted before it is
persisted. Matching versions do not guarantee identical behavior; the comparison reports
drift, it does not certify equivalence. Nothing here installs packages or launches containers.
"""

from __future__ import annotations

import importlib.metadata
import locale
import os
import platform
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .models import EnvironmentManifest, EnvValue, Provenance, Severity
from .security.redaction import DEFAULT_ENV_ALLOWLIST, REDACTED, is_sensitive_key, redact_mapping, redact_text
from .utils.timeutil import now_iso

# SQL/Spark settings whose value can change query *results* (semantic=True) or partitioning
# (and with it partition-dependent ids, random numbers and floating-point summation order).
SQL_CONF_CATALOG: dict[str, tuple[str, bool, Severity]] = {
    "spark.sql.session.timeZone": ("timestamp parsing, rendering and date functions change", True, Severity.HIGH),
    "spark.sql.ansi.enabled": (
        "overflow, invalid casts and division by zero raise instead of returning NULL",
        True,
        Severity.HIGH,
    ),
    "spark.sql.legacy.timeParserPolicy": (
        "date/time pattern parsing differs (LEGACY vs CORRECTED vs EXCEPTION)",
        True,
        Severity.HIGH,
    ),
    "spark.sql.caseSensitive": ("column resolution and duplicate-column handling change", True, Severity.MEDIUM),
    "spark.sql.storeAssignmentPolicy": ("implicit casts on INSERT differ (ANSI/LEGACY/STRICT)", True, Severity.MEDIUM),
    "spark.sql.parquet.datetimeRebaseModeInRead": (
        "ancient dates/timestamps in Parquet are read differently",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.parquet.datetimeRebaseModeInWrite": (
        "ancient dates/timestamps are written differently",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.parquet.int96RebaseModeInRead": (
        "INT96 timestamps before 1900 are read differently",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.decimalOperations.allowPrecisionLoss": (
        "decimal arithmetic result precision changes",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.mapKeyDedupPolicy": ("duplicate map keys raise or keep the last value", True, Severity.MEDIUM),
    "spark.sql.legacy.sizeOfNull": ("size(NULL) returns -1 or NULL", True, Severity.MEDIUM),
    "spark.sql.timestampType": ("TIMESTAMP means TIMESTAMP_LTZ or TIMESTAMP_NTZ", True, Severity.HIGH),
    "spark.sql.legacy.statisticalAggregate": ("stddev/variance of one row return NaN or NULL", True, Severity.LOW),
    "spark.sql.ansi.doubleQuotedIdentifiers": (
        "double-quoted text means identifier or string literal",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.legacy.charVarcharAsString": ("CHAR/VARCHAR padding and length checks change", True, Severity.LOW),
    "spark.sql.shuffle.partitions": (
        "partition counts change, which changes partition-dependent ids, rand() streams and float sum order",
        True,
        Severity.MEDIUM,
    ),
    "spark.sql.files.maxPartitionBytes": (
        "input split sizes change, which changes partition-dependent results",
        True,
        Severity.LOW,
    ),
    "spark.sql.adaptive.enabled": (
        "adaptive execution changes runtime partitioning and join strategies",
        False,
        Severity.LOW,
    ),
    "spark.sql.adaptive.coalescePartitions.enabled": (
        "post-shuffle partition counts change at runtime",
        False,
        Severity.LOW,
    ),
    "spark.sql.execution.arrow.pyspark.enabled": (
        "toPandas/createDataFrame conversion path changes type handling",
        True,
        Severity.LOW,
    ),
    "spark.sql.execution.pythonUDF.arrow.enabled": (
        "Python UDF argument/result conversion path changes",
        True,
        Severity.LOW,
    ),
    "spark.sql.optimizer.excludedRules": (
        "optimizer rules are disabled; results normally identical, plans differ",
        False,
        Severity.LOW,
    ),
    "spark.sql.autoBroadcastJoinThreshold": ("join strategy changes (performance only)", False, Severity.INFO),
    "spark.sql.parquet.outputTimestampType": (
        "timestamps are written as INT96 or INT64 (snapshot files differ)",
        False,
        Severity.LOW,
    ),
    "spark.speculation": (
        "speculative task copies can duplicate side effects of non-idempotent user code",
        False,
        Severity.MEDIUM,
    ),
}

# Settings applied to an isolated replay session (strict/compatible modes) when recorded.
SEMANTIC_SQL_CONF = [k for k, (_, semantic, _) in SQL_CONF_CATALOG.items() if semantic and k != "spark.speculation"]

KEY_PACKAGES = ("pyspark", "pyarrow", "pandas", "numpy", "delta-spark", "py4j", "wisen-sparkreplay")


def _obs(value: Any, detail: str | None = None) -> EnvValue:
    return EnvValue(
        value=value, provenance=Provenance.OBSERVED if value is not None else Provenance.MISSING, detail=detail
    )


def _java_version() -> EnvValue:
    home = os.environ.get("JAVA_HOME")
    if home:
        release = Path(home) / "release"
        try:
            for line in release.read_text(encoding="utf-8", errors="replace").splitlines():
                if line.startswith("JAVA_VERSION="):
                    return EnvValue(
                        value=line.split("=", 1)[1].strip().strip('"'),
                        provenance=Provenance.OBSERVED,
                        detail="JAVA_HOME/release",
                    )
        except OSError:
            pass
        m = re.search(r"jdk-?(\d+(?:\.\d+)*)", home)
        if m:
            return EnvValue(
                value=m.group(1), provenance=Provenance.INFERRED, detail="from the JAVA_HOME directory name"
            )
    return EnvValue(provenance=Provenance.MISSING, detail="JAVA_HOME not set; the driver JVM version was not observed")


def _pyspark_dir() -> Path | None:
    try:
        dist = importlib.metadata.distribution("pyspark")
    except importlib.metadata.PackageNotFoundError:
        return None
    p = Path(str(dist.locate_file("pyspark")))
    return p if p.is_dir() else None


def _scala_version(jar_names: list[str]) -> EnvValue:
    for name in jar_names:
        m = re.match(r"scala-library-(\d+\.\d+\.\d+)\.jar$", name)
        if m:
            return EnvValue(
                value=m.group(1),
                provenance=Provenance.INFERRED,
                detail="from the scala-library jar shipped with PySpark",
            )
    return EnvValue(provenance=Provenance.MISSING)


def _git_state(start: Path) -> dict[str, EnvValue]:
    """Read HEAD from the nearest .git directory without running git."""
    cur = start.resolve()
    for _ in range(40):
        git = cur / ".git"
        if git.is_file():  # worktree / submodule: "gitdir: path"
            try:
                target = git.read_text(encoding="utf-8").split(":", 1)[1].strip()
                git = (cur / target).resolve()
            except (OSError, IndexError):
                break
        if git.is_dir():
            try:
                head = (git / "HEAD").read_text(encoding="utf-8").strip()
            except OSError:
                break
            branch = None
            commit = None
            if head.startswith("ref:"):
                ref = head.split(":", 1)[1].strip()
                branch = ref.rsplit("/", 1)[-1]
                ref_file = git / ref
                if ref_file.is_file():
                    commit = ref_file.read_text(encoding="utf-8").strip()
                else:
                    packed = git / "packed-refs"
                    if packed.is_file():
                        for line in packed.read_text(encoding="utf-8").splitlines():
                            if line.endswith(" " + ref):
                                commit = line.split(" ", 1)[0]
            else:
                commit = head
            return {
                "git.commit": _obs(commit, "read from .git"),
                "git.branch": _obs(branch, "read from .git"),
                "git.dirty": EnvValue(
                    provenance=Provenance.MISSING, detail="working-tree state is not inspected (no git process is run)"
                ),
            }
        if cur.parent == cur:
            break
        cur = cur.parent
    return {"git.commit": EnvValue(provenance=Provenance.MISSING, detail="no .git directory found")}


def capture_environment(
    spark: Any = None,
    *,
    packages: bool = True,
    env_allowlist: list[str] | None = None,
    user_supplied: dict[str, Any] | None = None,
    cwd: str | os.PathLike[str] | None = None,
) -> EnvironmentManifest:
    values: dict[str, EnvValue] = {
        "python.version": _obs(platform.python_version()),
        "python.implementation": _obs(platform.python_implementation()),
        "os.system": _obs(platform.system()),
        "os.release": _obs(platform.release()),
        "cpu.architecture": _obs(platform.machine()),
        "cpu.count": _obs(os.cpu_count()),
        "locale": _obs(".".join(x for x in locale.getlocale() if x) or None),
        "timezone.local": _obs(time.tzname[0] if time.tzname else None, "driver process local time zone"),
        "java.version": _java_version(),
    }
    try:
        values["pyspark.version"] = _obs(importlib.metadata.version("pyspark"))
    except importlib.metadata.PackageNotFoundError:
        values["pyspark.version"] = EnvValue(
            provenance=Provenance.MISSING, detail="pyspark distribution metadata not found"
        )
    jar_names: list[str] = []
    pdir = _pyspark_dir()
    if pdir is not None and (pdir / "jars").is_dir():
        jar_names = sorted(p.name for p in (pdir / "jars").iterdir() if p.suffix == ".jar")
    values["scala.version"] = _scala_version(jar_names)
    values.update(_git_state(Path(cwd or os.getcwd())))

    spark_conf: dict[str, str] = {}
    sql_conf: dict[str, str] = {}
    redacted_keys: list[str] = []
    jvm_deps: list[str] = []
    if spark is not None:
        try:
            values["spark.version"] = _obs(str(spark.version))
        except Exception:  # noqa: BLE001
            values["spark.version"] = EnvValue(provenance=Provenance.MISSING)
        raw: dict[str, str] = {}
        try:
            raw = dict(spark.sparkContext.getConf().getAll())
            values["spark.connect"] = _obs(False)
        except Exception:  # noqa: BLE001 - Spark Connect has no SparkContext
            values["spark.connect"] = EnvValue(
                value=True, provenance=Provenance.INFERRED, detail="no SparkContext available"
            )
            try:
                raw = dict(spark.conf.getAll)
            except Exception:  # noqa: BLE001
                raw = {}
        spark_conf, redacted_keys = redact_mapping(raw)
        for key in SQL_CONF_CATALOG:
            try:
                v = spark.conf.get(key, None)
            except Exception:  # noqa: BLE001 - key unknown in this Spark version
                v = None
            if v is not None:
                sql_conf[key] = REDACTED if is_sensitive_key(key) else str(v)
        values["spark.master"] = _obs(spark_conf.get("spark.master"))
        values["spark.app.name"] = _obs(spark_conf.get("spark.app.name"))
        values["session.timezone"] = _obs(sql_conf.get("spark.sql.session.timeZone"))
        image = spark_conf.get("spark.kubernetes.container.image")
        if image:
            values["container.image"] = _obs(image, "spark.kubernetes.container.image")
        for key in ("spark.jars.packages", "spark.jars"):
            if spark_conf.get(key):
                jvm_deps.extend(x.strip() for x in str(spark_conf[key]).split(",") if x.strip())
    else:
        values["spark.version"] = EnvValue(provenance=Provenance.MISSING, detail="no Spark session supplied")
    jvm_deps.extend(f"pyspark/jars/{n}" for n in jar_names)

    allow = set(DEFAULT_ENV_ALLOWLIST) | set(env_allowlist or [])
    env_vars: dict[str, str] = {}
    for key in sorted(allow):
        if key in os.environ:
            if is_sensitive_key(key):
                env_vars[key] = REDACTED
                redacted_keys.append(f"env:{key}")
            else:
                env_vars[key] = redact_text(os.environ[key])
    if "container.image" not in values:
        img = os.environ.get("CONTAINER_IMAGE") or os.environ.get("IMAGE_TAG")
        values["container.image"] = (
            _obs(img, "environment variable") if img else EnvValue(provenance=Provenance.MISSING)
        )
    deployment = None
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        deployment = f"databricks {os.environ['DATABRICKS_RUNTIME_VERSION']}"
    elif os.environ.get("EMR_RELEASE_LABEL"):
        deployment = f"emr {os.environ['EMR_RELEASE_LABEL']}"
    elif os.environ.get("DATAPROC_IMAGE_VERSION"):
        deployment = f"dataproc {os.environ['DATAPROC_IMAGE_VERSION']}"
    elif os.environ.get("KUBERNETES_SERVICE_HOST"):
        deployment = "kubernetes"
    values["deployment"] = EnvValue(
        value=deployment, provenance=Provenance.INFERRED if deployment else Provenance.MISSING
    )

    pkgs: dict[str, str] = {}
    if packages:
        for dist in importlib.metadata.distributions():
            name = (dist.metadata["Name"] or "").strip().lower().replace("_", "-")
            if name:
                pkgs[name] = dist.version
    user = dict(user_supplied or {})
    for k, v in user.items():
        values[k] = EnvValue(value=v, provenance=Provenance.USER)
    return EnvironmentManifest(
        captured_at=now_iso(),
        values=values,
        packages=dict(sorted(pkgs.items())),
        spark_conf=dict(sorted(spark_conf.items())),
        sql_conf=sql_conf,
        env_vars=env_vars,
        jvm_dependencies=jvm_deps,
        redacted_keys=sorted(set(redacted_keys)),
        user_supplied=user,
    )


@dataclass
class EnvironmentDifference:
    category: str  # runtime | spark | sql_conf | package | jvm | system | source_control
    key: str
    before: Any
    after: Any
    severity: Severity
    impact: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "category": self.category,
            "key": self.key,
            "before": self.before,
            "after": self.after,
            "severity": self.severity.value,
            "impact": self.impact,
        }


@dataclass
class EnvironmentComparison:
    differences: list[EnvironmentDifference] = field(default_factory=list)
    missing: list[str] = field(default_factory=list)

    @property
    def drifted(self) -> bool:
        return bool(self.differences)

    def by_severity(self, minimum: Severity = Severity.LOW) -> list[EnvironmentDifference]:
        return [d for d in self.differences if d.severity.rank >= minimum.rank]

    def as_dict(self) -> dict[str, Any]:
        return {"differences": [d.as_dict() for d in self.differences], "missing": self.missing}


def _minor(v: Any) -> str | None:
    if not v:
        return None
    parts = str(v).split(".")
    return ".".join(parts[:2])


def _major(v: Any) -> str | None:
    if not v:
        return None
    s = str(v)
    if s.startswith("1."):  # Java 1.8
        return s.split(".")[1]
    return s.split(".")[0]


def compare_environments(before: EnvironmentManifest, after: EnvironmentManifest) -> EnvironmentComparison:
    out = EnvironmentComparison()
    add = out.differences.append

    def val(m: EnvironmentManifest, k: str) -> Any:
        return m.get(k)

    checks: list[tuple[str, str, Callable[[Any, Any], bool], Severity, str]] = [
        (
            "spark",
            "spark.version",
            lambda a, b: _minor(a) != _minor(b),
            Severity.HIGH,
            "Spark minor version differs: SQL semantics, defaults and plans can change",
        ),
        (
            "spark",
            "spark.version",
            lambda a, b: _minor(a) == _minor(b) and a != b,
            Severity.LOW,
            "Spark maintenance release differs",
        ),
        ("runtime", "pyspark.version", lambda a, b: a != b, Severity.MEDIUM, "PySpark version differs"),
        (
            "runtime",
            "python.version",
            lambda a, b: _minor(a) != _minor(b),
            Severity.MEDIUM,
            "Python minor version differs (UDF behavior, hash seeds, float formatting)",
        ),
        (
            "runtime",
            "java.version",
            lambda a, b: _major(a) != _major(b),
            Severity.MEDIUM,
            "Java major version differs (date/time and locale data, numerics)",
        ),
        (
            "runtime",
            "scala.version",
            lambda a, b: _minor(a) != _minor(b),
            Severity.MEDIUM,
            "Scala binary version differs (JVM libraries must match)",
        ),
        ("system", "os.system", lambda a, b: a != b, Severity.LOW, "operating system differs"),
        (
            "system",
            "cpu.architecture",
            lambda a, b: a != b,
            Severity.LOW,
            "CPU architecture differs (floating-point and native libraries)",
        ),
        (
            "system",
            "locale",
            lambda a, b: a != b,
            Severity.LOW,
            "locale differs (formatting of numbers and dates in user code)",
        ),
        ("source_control", "git.commit", lambda a, b: a != b, Severity.MEDIUM, "application source version differs"),
        ("system", "container.image", lambda a, b: a != b, Severity.MEDIUM, "container image differs"),
    ]
    for category, key, differs, severity, impact in checks:
        a, b = val(before, key), val(after, key)
        if a is None or b is None:
            if (a is None) != (b is None):
                out.missing.append(key)
            continue
        if differs(a, b):
            add(EnvironmentDifference(category, key, a, b, severity, impact))
    for key, (impact, _semantic, severity) in SQL_CONF_CATALOG.items():
        a = before.sql_conf.get(key, before.spark_conf.get(key))
        b = after.sql_conf.get(key, after.spark_conf.get(key))
        if a != b and not (a is None and b is None):
            add(EnvironmentDifference("sql_conf", key, a, b, severity, impact))
    pa, pb = before.packages, after.packages
    if pa and pb:
        for name in sorted(set(pa) | set(pb)):
            a, b = pa.get(name), pb.get(name)
            if a == b:
                continue
            key_pkg = name in KEY_PACKAGES
            sev = Severity.MEDIUM if key_pkg else Severity.INFO
            what = "added" if a is None else "removed" if b is None else "changed"
            add(EnvironmentDifference("package", name, a, b, sev, f"Python package {what}"))
    ja, jb = set(before.jvm_dependencies), set(after.jvm_dependencies)
    for dep in sorted(ja ^ jb):
        if dep.startswith("pyspark/jars/"):
            continue  # covered by the PySpark/Spark version comparison
        add(
            EnvironmentDifference(
                "jvm",
                dep,
                dep if dep in ja else None,
                dep if dep in jb else None,
                Severity.MEDIUM,
                "JVM dependency added or removed",
            )
        )
    return out


def environment_fingerprint(m: EnvironmentManifest) -> str:
    from .utils.hashing import sha256_text
    from .utils.jsonutil import canonical_dumps

    core = {
        "values": {
            k: v.value
            for k, v in m.values.items()
            if k
            in (
                "python.version",
                "pyspark.version",
                "spark.version",
                "java.version",
                "scala.version",
                "os.system",
                "cpu.architecture",
            )
        },
        "sql_conf": m.sql_conf,
        "packages": {k: v for k, v in m.packages.items() if k in KEY_PACKAGES},
    }
    return sha256_text(canonical_dumps(core))[:16]


# ---------------------------------------------------------------------- reproduction helpers


def requirements_txt(m: EnvironmentManifest, *, only: list[str] | None = None) -> str:
    lines = [
        "# Generated by wisen-sparkreplay from a recorded environment manifest.",
        f"# captured_at: {m.captured_at}",
    ]
    lines.append("# Exact pins reproduce package versions, not the full runtime (Java, OS, cluster).")
    names = only or sorted(m.packages)
    for name in names:
        if name in m.packages:
            lines.append(f"{name}=={m.packages[name]}")
    return "\n".join(lines) + "\n"


def dockerfile_candidate(m: EnvironmentManifest) -> str:
    """A *candidate* Dockerfile. It is not built or run; review it before use."""
    py = _minor(m.get("python.version")) or "3.12"
    java = _major(m.get("java.version")) or "17"
    pyspark = m.packages.get("pyspark") or m.get("pyspark.version")
    lines = [
        "# Candidate reproduction image generated by wisen-sparkreplay. Review before use:",
        "# it reproduces Python/Java/PySpark versions, not cluster configuration or data access.",
        f"FROM python:{py}-slim",
        "RUN apt-get update && apt-get install -y --no-install-recommends "
        f"openjdk-{java}-jre-headless && rm -rf /var/lib/apt/lists/*",
        "COPY requirements.txt /tmp/requirements.txt",
        "RUN pip install --no-cache-dir -r /tmp/requirements.txt",
    ]
    if pyspark:
        lines.append(f"# pyspark=={pyspark} is pinned in requirements.txt")
    tz = m.get("session.timezone")
    if tz:
        lines.append(f"ENV TZ={tz}")
    return "\n".join(lines) + "\n"


def conda_environment_candidate(m: EnvironmentManifest, name: str = "sparkreplay-repro") -> str:
    py = m.get("python.version") or "3.12"
    java = _major(m.get("java.version")) or "17"
    lines = [
        f"name: {name}",
        "channels: [conda-forge]",
        "dependencies:",
        f"  - python={py}",
        f"  - openjdk={java}",
        "  - pip",
        "  - pip:",
    ]
    for pkg in KEY_PACKAGES:
        if pkg in m.packages and pkg != "wisen-sparkreplay":
            lines.append(f"    - {pkg}=={m.packages[pkg]}")
    return "\n".join(lines) + "\n"
