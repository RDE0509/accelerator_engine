"""Error taxonomy. Only TransientError is ever retried (CLAUDE.md retries policy)."""

from __future__ import annotations


class RdaError(Exception):
    """Base error. Every failure message states stage, cause and next action."""

    def __init__(self, cause: str, *, stage: str | None = None, next_action: str | None = None) -> None:
        self.cause = cause
        self.stage = stage
        self.next_action = next_action or "Check the run details and contact a Steward or Admin."
        super().__init__(self.message)

    @property
    def message(self) -> str:
        prefix = f"[{self.stage}] " if self.stage else ""
        return f"{prefix}{self.cause} Next action: {self.next_action}"

    def with_stage(self, stage: str) -> RdaError:
        if self.stage is None:
            self.stage = stage
            self.args = (self.message,)
        return self


class TransientError(RdaError):
    """Connection timeout, DB connection reset, object storage 5xx. Retried per config."""


class ValidationFailure(RdaError):
    """Data, schema or rule failure. Never retried."""


class SecurityRejection(RdaError):
    """Intake security check failed. The run becomes 'blocked'. Never retried."""

    def __init__(self, code: str, cause: str, next_action: str | None = None) -> None:
        self.code = code
        self.malware_engine: str | None = None  # signature version of the scan that found malware
        super().__init__(cause, stage="secure", next_action=next_action or "Upload a corrected file.")


class PermissionFailure(RdaError):
    """Permission or credential failure. Never retried."""


class ConfigError(RdaError):
    """Invalid template or dataset configuration. Never retried."""


class StateError(RdaError):
    """Illegal run state transition."""


class BlockedRun(RdaError):
    """A block rule, drift or the publish gate stopped the run before publish."""

    def __init__(
        self, cause: str, *, stage: str | None = None, next_action: str | None = None, kind: str = "block"
    ) -> None:
        self.kind = kind
        super().__init__(cause, stage=stage, next_action=next_action)
