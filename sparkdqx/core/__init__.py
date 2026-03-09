"""sparkdqx.core — shared models, enums, and annotations."""
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import ErrorType, Pillar, Severity
from sparkdqx.core.models import (
    BaseCheck,
    CheckResult,
    PillarResult,
    ValidatorResult,
    ValidationError,
    ValidationWarning,
    ValidationSummary,
)

__all__ = [
    "dq_pillar",
    "ErrorType",
    "Pillar",
    "Severity",
    "BaseCheck",
    "CheckResult",
    "PillarResult",
    "ValidatorResult",
    "ValidationError",
    "ValidationWarning",
    "ValidationSummary",
]
