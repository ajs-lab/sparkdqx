"""
sparkdqx.checks.semantic.postal_code_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
US postal code validation check.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_POSTAL_US_PATTERN = r"^\d{5}(-\d{4})?$"


@dq_pillar(Pillar.CONFORMITY)
class USPostalCodeCheck(BaseCheck):
    """Assert column value is a valid US ZIP code (5-digit or ZIP+4)."""

    default_pillar = Pillar.CONFORMITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = RegexCheck(column=column, pattern=_POSTAL_US_PATTERN, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_us_postal_code"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is not a valid US postal code")

    def validate_params(self) -> None:
        self._delegate.validate_params()
