"""
sparkdqx.checks.semantic.email_check
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Email address validation check.

Publisher : ajslab  |  Product : ajslab-sparkdqx
"""
from __future__ import annotations

import pyspark.sql.functions as F

from sparkdqx.checks.primitives.regex_check import RegexCheck
from sparkdqx.core.annotations import dq_pillar
from sparkdqx.core.constants import Pillar, Severity
from sparkdqx.core.models import BaseCheck

_EMAIL_PATTERN = r"^[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}$"


@dq_pillar(Pillar.CONFORMITY)
class EmailCheck(BaseCheck):
    """Assert column value is a valid email address (RFC-5321 simplified).
    Delegates predicate to RegexCheck — no pattern duplication.
    """

    default_pillar = Pillar.CONFORMITY

    def __init__(self, *, column: str, severity: Severity = Severity.ERROR, pillar_override=None):
        super().__init__(column=column, severity=severity, pillar_override=pillar_override)
        self._delegate = RegexCheck(column=column, pattern=_EMAIL_PATTERN, severity=severity)

    @property
    def check_id(self) -> str:
        return "is_email"

    def predicate_expr(self):
        return self._delegate.predicate_expr()

    def error_expr(self):
        return F.lit(f"Column '{self.column}' is not a valid email address")

    def validate_params(self) -> None:
        self._delegate.validate_params()
