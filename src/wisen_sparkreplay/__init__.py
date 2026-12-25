"""wisen-sparkreplay: execution recording, time-travel debugging and replay for Apache PySpark.

>>> from wisen_sparkreplay import SparkReplay, expr     # doctest: +SKIP
>>> replay = SparkReplay(spark=spark, repository="./spark-replay")
>>> with replay.record("customer_etl") as run:
...     customers = run.track(spark.read.parquet("customers.parquet"), name="customers", snapshot=True)
...     active = customers.filter("active = true").named("active_customers")
...     run.snapshot(active.groupBy("country").count().named("country_summary"), "country_summary")
"""

from ._version import __version__
from .config import ReplayPolicy, load_policy
from .exceptions import (
    ApprovalRequiredError,
    IntegrityError,
    NotFoundError,
    PolicyViolationError,
    ReplayError,
    SparkReplayError,
    UnsupportedReplayError,
    ValidationFailedError,
)
from .models import Outcome, RecordingLevel, RunStatus, SnapshotKind
from .recording import RecordingSession, ReplayExpr, TrackedDataFrame, expr
from .replay import CancellationToken, ReplayMode, ReplayPlan, ReplayResult
from .replay_api import SparkReplay
from .validation import ValidationResult

__all__ = [
    "ApprovalRequiredError",
    "CancellationToken",
    "IntegrityError",
    "NotFoundError",
    "Outcome",
    "PolicyViolationError",
    "RecordingLevel",
    "RecordingSession",
    "ReplayError",
    "ReplayExpr",
    "ReplayMode",
    "ReplayPlan",
    "ReplayPolicy",
    "ReplayResult",
    "RunStatus",
    "SnapshotKind",
    "SparkReplay",
    "SparkReplayError",
    "TrackedDataFrame",
    "UnsupportedReplayError",
    "ValidationFailedError",
    "ValidationResult",
    "__version__",
    "expr",
    "load_policy",
]
