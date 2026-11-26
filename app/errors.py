from __future__ import annotations

from typing import Any


class ScheduleValidationError(ValueError):
    """Raised when the submitted scheduling document is malformed."""

    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class PlanNotFoundError(KeyError):
    pass


class BatchNotFoundError(KeyError):
    pass


class OperationNotFoundError(KeyError):
    pass


class InvalidReportStateError(RuntimeError):
    def __init__(self, message: str, *, code: str = "INVALID_STATE", details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = details or {}
