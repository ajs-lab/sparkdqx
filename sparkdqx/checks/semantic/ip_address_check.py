"""
sparkdqx.checks.semantic.ip_address_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
IPv4 address format validation check.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_IPV4_PATTERN = r"^(\d{1,3}\.){3}\d{1,3}$"


@dq_pillar(Pillar.CONFORMITY)
class IPv4Check(BaseCheck):
    """Assert column value is a valid IPv4 address (format check only)."""

    default_pillar = Pillar.CONFORMITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = RegexCheck(column=column, pattern=_IPV4_PATTERN, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_ipv4"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is not a valid IPv4 address")

    def validate_params(self) -> None:
        self._delegate.validate_params()
