"""
sparkdqx.checks.semantic.uuid_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
UUID validation check.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_UUID_PATTERN = (
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}"
    r"-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)


@dq_pillar(Pillar.CONFORMITY)
class UUIDCheck(BaseCheck):
    """Assert column value is a valid UUID (any version)."""

    default_pillar = Pillar.CONFORMITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = RegexCheck(column=column, pattern=_UUID_PATTERN, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_uuid"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is not a valid UUID")

    def validate_params(self) -> None:
        self._delegate.validate_params()
