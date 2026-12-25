"""Exception hierarchy. Every error raised on purpose by the package derives from SparkReplayError."""

from __future__ import annotations


class SparkReplayError(Exception):
    """Base class for all wisen-sparkreplay errors."""


class ConfigurationError(SparkReplayError):
    """Invalid configuration or policy."""


class RepositoryError(SparkReplayError):
    """The replay repository is missing, corrupt or incompatible."""


class NotFoundError(SparkReplayError, KeyError):
    """A run, snapshot, node, reference or artifact does not exist."""

    def __str__(self) -> str:  # KeyError quotes its message; keep it readable
        return str(self.args[0]) if self.args else "not found"


class AmbiguousReferenceError(SparkReplayError):
    """A reference (prefix, name) matches more than one object."""


class ImmutableArtifactError(SparkReplayError):
    """An attempt to modify an immutable artifact (commit, finalized manifest, tag without force)."""


class IntegrityError(SparkReplayError):
    """Stored content does not match its recorded hash."""


class ApprovalRequiredError(SparkReplayError):
    """The operation has side effects or deletes data and needs explicit approval."""


class PolicyViolationError(SparkReplayError):
    """The operation is forbidden by the active policy (privacy, side effects, budgets)."""


class RecordingError(SparkReplayError):
    """Recording failed or was used incorrectly."""


class SnapshotError(SparkReplayError):
    """A snapshot could not be created, published or loaded."""


class BudgetExceededError(PolicyViolationError):
    """A snapshot, storage or runtime budget was exceeded."""


class StaleReferenceError(SparkReplayError):
    """A reference points to an expired, deleted or modified artifact."""


class ReplayError(SparkReplayError):
    """A replay could not be planned or executed."""


class UnsupportedReplayError(ReplayError):
    """The requested replay is not supported with the available evidence (strict mode)."""

    def __init__(self, message: str, reasons: list[str] | None = None) -> None:
        super().__init__(message)
        self.reasons = list(reasons or [])


class ReplayCancelledError(ReplayError):
    """The replay was cancelled or exceeded its runtime budget."""


class ValidationFailedError(SparkReplayError, AssertionError):
    """Raised by ``assert_equivalent`` when a validation did not pass under its declared policy."""


class OptionalDependencyError(SparkReplayError, ImportError):
    """A feature needs an optional dependency that is not installed."""

    def __init__(self, feature: str, extra: str, package: str) -> None:
        super().__init__(f'{feature} needs the optional package "{package}": pip install "wisen-sparkreplay[{extra}]"')
        self.feature = feature
        self.extra = extra
        self.package = package


class SparkUnavailableError(SparkReplayError):
    """The operation needs a Spark session and none was configured."""


class UnsafeArchiveError(SparkReplayError):
    """An imported bundle or archive failed a safety check (path traversal, size, links)."""


class AIProviderError(SparkReplayError):
    """The optional AI provider failed or returned unusable output."""


class AuthorizationError(SparkReplayError):
    """A feature that sends data outside the machine was not authorized."""


class PluginError(SparkReplayError):
    """A plugin failed to load or is incompatible."""
