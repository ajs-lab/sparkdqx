"""
sparkdqx.checks.semantic.url_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
URL validation check.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_URL_PATTERN = r"^https?://[^\s/$.?#].[^\s]*$"


@dq_pillar(Pillar.CONFORMITY)
class URLCheck(BaseCheck):
    """Assert column value is a valid HTTP/HTTPS URL."""

    default_pillar = Pillar.CONFORMITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = RegexCheck(column=column, pattern=_URL_PATTERN, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_url"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is not a valid URL")

    def validate_params(self) -> None:
        self._delegate.validate_params()
